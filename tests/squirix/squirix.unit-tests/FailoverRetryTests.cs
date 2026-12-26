using System;
using System.Collections.Generic;
using System.IO;
using System.Net.Http;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Attributes;
using Squirix.Internal;
using Squirix.TestKit;
using Squirix.Transport;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.UnitTests;

/// <summary>Bootstrap failover preserves the logical operation across endpoint switches.</summary>
[Immutable]
public sealed class FailoverRetryTests
{
    private static readonly string[] BootstrapEndpoints = ["endpoint-0", "endpoint-1"];

    /// <summary>Switching bootstrap endpoints reuses the same operation id for idempotent recovery.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task BootstrapSwitchPreservesOperationId(CancellationToken cancellationToken)
    {
        var failover = new EndpointFailover(BootstrapEndpoints, "endpoint-0", TimeSpan.FromSeconds(30), TimeProvider.System);
        var observer = new OperationObserver("operation-preserve-1");

        var value = await failover.ExecuteAsync(
            static (nodeId, state, _, _) =>
            {
                state.Observed.Add((nodeId, state.OperationId));
                return string.Equals(nodeId, "endpoint-0", StringComparison.Ordinal)
                    ? throw new SquirixTransportException(new CallStatus(CacheTransportStatusCode.Unavailable, "down"))
                    : new ValueTask<int>(42);
            },
            observer,
            cancellationToken);

        _ = await Assert.That(value).IsEqualTo(42);
        _ = await Assert.That(observer.Observed.Count).IsEqualTo(2);
        _ = await Assert.That(observer.Observed[0].NodeId).IsEqualTo("endpoint-0");
        _ = await Assert.That(observer.Observed[1].NodeId).IsEqualTo("endpoint-1");
        _ = await Assert.That(observer.Observed[0].OperationId).IsEqualTo(observer.OperationId);
        _ = await Assert.That(observer.Observed[1].OperationId).IsEqualTo(observer.OperationId);

        var nextEndpoint = await failover.ExecuteAsync(static (nodeId, _, _, _) => ValueTask.FromResult(nodeId), 0, cancellationToken);
        _ = await Assert.That(nextEndpoint).IsEqualTo("endpoint-1");
    }

    /// <summary>An expired shared deadline rejects the operation before the first attempt.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ExpiredDeadlineRejectsBeforeFirstAttempt(CancellationToken cancellationToken)
    {
        var failover = new EndpointFailover(BootstrapEndpoints, "endpoint-0", TimeSpan.FromMilliseconds(500), new SteppingTimeProvider(TimeSpan.FromSeconds(1)));
        var observer = new OperationObserver("operation-expired-1");

        var error = await AsyncAssert.ThrowsAsync<SquirixTransportException, int>(
            failover.ExecuteAsync(
                static (nodeId, state, _, _) =>
                {
                    state.Observed.Add((nodeId, state.OperationId));
                    return new ValueTask<int>(42);
                },
                observer,
                cancellationToken),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);

        _ = await Assert.That(error.StatusCode).IsEqualTo(CacheTransportStatusCode.DeadlineExceeded);
        _ = await Assert.That(observer.Observed).IsEmpty();
    }

    /// <summary>A second stale term propagates instead of bouncing between endpoints.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task SecondStaleTermPropagatesWithoutBouncing(CancellationToken cancellationToken)
    {
        var failover = new EndpointFailover(BootstrapEndpoints, "endpoint-0", TimeSpan.FromSeconds(30), TimeProvider.System);
        var observer = new OperationObserver("operation-stale-2");

        var error = await AsyncAssert.ThrowsAsync<SquirixTransportException, int>(
            failover.ExecuteAsync<OperationObserver, int>(
                static (nodeId, state, _, _) =>
                {
                    state.Observed.Add((nodeId, state.OperationId));
                    throw new SquirixTransportException(new CallStatus(CacheTransportStatusCode.FailedPrecondition, "stale-term"));
                },
                observer,
                cancellationToken),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);

        _ = await Assert.That(error.StatusCode).IsEqualTo(CacheTransportStatusCode.FailedPrecondition);
        _ = await Assert.That(observer.Observed.Count).IsEqualTo(2);
    }

    /// <summary>A stale term reroutes once to the next endpoint under the shared deadline.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task StaleTermReroutesOnceWithOperationId(CancellationToken cancellationToken)
    {
        var failover = new EndpointFailover(BootstrapEndpoints, "endpoint-0", TimeSpan.FromSeconds(30), TimeProvider.System);
        var observer = new OperationObserver("operation-stale-1");

        var value = await failover.ExecuteAsync(
            static (nodeId, state, _, _) =>
            {
                state.Observed.Add((nodeId, state.OperationId));
                return string.Equals(nodeId, "endpoint-0", StringComparison.Ordinal)
                    ? throw new SquirixTransportException(new CallStatus(CacheTransportStatusCode.FailedPrecondition, "stale-term"))
                    : new ValueTask<int>(42);
            },
            observer,
            cancellationToken);

        _ = await Assert.That(value).IsEqualTo(42);
        _ = await Assert.That(observer.Observed.Count).IsEqualTo(2);
        _ = await Assert.That(observer.Observed[0].OperationId).IsEqualTo(observer.OperationId);
        _ = await Assert.That(observer.Observed[1].OperationId).IsEqualTo(observer.OperationId);
    }

    /// <summary>HTTP and I/O transport failures reroute to the next endpoint.</summary>
    /// <param name="httpFailure">Whether to inject an HTTP failure instead of an I/O failure.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task TransportFailureSwitchesEndpoint(bool httpFailure, CancellationToken cancellationToken)
    {
        var failover = new EndpointFailover(BootstrapEndpoints, "endpoint-0", TimeSpan.FromSeconds(30), TimeProvider.System);
        var observer = new OperationObserver("operation-transport-1");
        Exception error = httpFailure ? new HttpRequestException("down") : new IOException("down");

        var value = await failover.ExecuteAsync(
            static (nodeId, state, _, _) =>
            {
                state.Observer.Observed.Add((nodeId, state.Observer.OperationId));
                return string.Equals(nodeId, "endpoint-0", StringComparison.Ordinal) ? throw state.Error : new ValueTask<int>(42);
            },
            (Observer: observer, Error: error),
            cancellationToken);

        _ = await Assert.That(value).IsEqualTo(42);
        _ = await Assert.That(observer.Observed.Count).IsEqualTo(2);
    }

    /// <summary>An unknown bootstrap primary is a configuration error.</summary>
    [Test]
    public void UnknownPrimaryThrows() => _ = ExceptionAssert.For<InvalidOperationException>().Throws(
        BootstrapEndpoints,
        static endpoints => _ = new EndpointFailover(endpoints, "unknown", TimeSpan.FromSeconds(30), TimeProvider.System));

    private sealed class OperationObserver
    {
        internal OperationObserver(string operationId)
        {
            OperationId = operationId;
        }

        internal List<(string NodeId, string OperationId)> Observed { get; } = [];

        internal string OperationId { get; }
    }

    private sealed class SteppingTimeProvider : TimeProvider
    {
        private readonly TimeSpan _step;
        private DateTimeOffset _now = new(2030, 1, 1, 0, 0, 0, TimeSpan.Zero);

        internal SteppingTimeProvider(TimeSpan step)
        {
            _step = step;
        }

        public override DateTimeOffset GetUtcNow()
        {
            var current = _now;
            _now += _step;
            return current;
        }
    }
}
