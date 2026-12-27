using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Attributes;
using Squirix.Internal;
using Squirix.Internal.Cluster.Reliability;
using Squirix.Internal.Cluster.Transport;
using Squirix.Networking.Scurry;
using Squirix.Testing;
using Squirix.TestKit;
using Squirix.Transport;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using TUnit.Mocks;
using TUnit.Mocks.Arguments;
using TUnit.Mocks.Generated;

namespace Squirix.UnitTests;

/// <summary>Covers the absolute operation deadline on the production client call path.</summary>
[Immutable]
public sealed class OperationDeadlineTests
{
    private static readonly DateTimeOffset ClockStart = new(2000, 1, 1, 0, 0, 0, TimeSpan.Zero);
    private static readonly TimeSpan CompletionBound = TimeSpan.FromSeconds(5);
    private static readonly TimeSpan LongDeadline = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan LongPerAttempt = TimeSpan.FromHours(1);
    private static readonly TimeSpan ShortDeadline = TimeSpan.FromMilliseconds(400);

    private enum TransportMode
    {
        Hang = 0,
        Unavailable = 1,
        Succeed = 2,
        WireDeadline = 3,
    }

    /// <summary>Caller cancellation is still reported as cancellation, not as a deadline failure.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task CallerCancelSurfacesOperationCanceled(CancellationToken cancellationToken)
    {
        using var callerSource = new CancellationTokenSource();
        await using var harness = new Harness("deadline-cancel", LongDeadline, TransportMode.Hang, TransportMode.Hang);

        var operation = GetAsync(harness.Cache, callerSource.Token);
        _ = await Assert.That(await harness.FirstTransport.WaitForCallAsync()).IsTrue();
        await callerSource.CancelAsync();

        _ = await AsyncAssert.ThrowsAnyAsync<OperationCanceledException, bool>(operation, TimeSpan.FromSeconds(30), TimeProvider.System, cancellationToken);
    }

    /// <summary>A caller token cancelled while queued on the peer semaphore is cancellation, not a deadline failure.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task CallerCancelWhileQueuedIsCancellation(CancellationToken cancellationToken)
    {
        var peer = $"deadline-queued-cancel-{Guid.NewGuid():N}";
        using var sink = new MeasurementSink("Squirix");
        using var holderSource = new CancellationTokenSource();
        using var queuedSource = new CancellationTokenSource();
        await using var harness = new Harness(peer, LongDeadline, TransportMode.Hang, TransportMode.Hang, 1, true);

        var holder = GetAsync(harness.Cache, holderSource.Token);
        _ = await Assert.That(await harness.FirstTransport.WaitForCallAsync()).IsTrue();
        var callsBeforeQueued = harness.FirstTransport.GetCalls().Count;

        var queued = GetAsync(harness.Cache, queuedSource.Token);
        await queuedSource.CancelAsync();
        _ = await AsyncAssert.ThrowsAnyAsync<OperationCanceledException, bool>(queued, TimeSpan.FromSeconds(30), TimeProvider.System, cancellationToken);

        await holderSource.CancelAsync();
        _ = await AsyncAssert.ThrowsAnyAsync<OperationCanceledException, bool>(holder, TimeSpan.FromSeconds(30), TimeProvider.System, cancellationToken);

        _ = await Assert.That(harness.FirstTransport.GetCalls().Count).IsEqualTo(callsBeforeQueued);
        _ = await Assert.That(sink.HasEvent("squirix_rpc_timeouts_total", ("peer", peer), ("kind", "deadline_budget"))).IsFalse();
    }

    /// <summary>A caller token that is never cancelled does not lift the deadline.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task CallerTokenStillBoundedByDeadline(CancellationToken cancellationToken)
    {
        using var callerSource = new CancellationTokenSource();
        await using var harness = new Harness("deadline-token", ShortDeadline, TransportMode.Hang, TransportMode.Hang);

        var operation = GetAsync(harness.Cache, callerSource.Token);
        _ = await Assert.That(await harness.FirstTransport.WaitForCallAsync()).IsTrue();
        var pending = !operation.IsCompleted;
        harness.Clock.Advance(ShortDeadline);
        var error = await AsyncAssert.ThrowsAsync<SquirixTransportException, bool>(operation, TimeSpan.FromSeconds(30), TimeProvider.System, cancellationToken);

        _ = await Assert.That(pending).IsTrue();
        _ = await Assert.That(error.StatusCode).IsEqualTo(CacheTransportStatusCode.DeadlineExceeded);
    }

    /// <summary>The deadline budget metric is recorded when the deadline ends a call.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task DeadlineBudgetMetricIsRecorded(CancellationToken cancellationToken)
    {
        var peer = $"deadline-metric-{Guid.NewGuid():N}";
        using var sink = new MeasurementSink("Squirix");
        await using var harness = new Harness(peer, ShortDeadline, TransportMode.Hang, TransportMode.Hang);

        var operation = GetAsync(harness.Cache, CancellationToken.None);
        _ = await Assert.That(await harness.FirstTransport.WaitForCallAsync()).IsTrue();
        harness.Clock.Advance(ShortDeadline);
        _ = await AsyncAssert.ThrowsAsync<SquirixTransportException, bool>(operation, TimeSpan.FromSeconds(30), TimeProvider.System, cancellationToken);

        _ = await Assert.That(sink.HasEvent("squirix_rpc_timeouts_total", ("peer", peer), ("kind", "deadline_budget"))).IsTrue();
    }

    /// <summary>The same absolute UTC deadline is sent on every attempt and endpoint.</summary>
    [Test]
    public async Task DeadlineReachesCallOptionsAsUtc()
    {
        await using var harness = new Harness("deadline-options", ShortDeadline, TransportMode.Unavailable, TransportMode.Succeed);

        var expectedDeadline = harness.Clock.GetUtcNow().UtcDateTime + ShortDeadline;
        _ = await GetAsync(harness.Cache, CancellationToken.None);

        var captured = harness.AllCalls();
        _ = await Assert.That(captured.Count).IsGreaterThan(1);
        var first = await Assert.That(captured[0].Deadline).IsNotNull();
        _ = await Assert.That(first.Kind).IsEqualTo(DateTimeKind.Utc);

        // Each attempt rebuilds the gRPC deadline from the shared budget; on a frozen clock every attempt sends exactly the operation deadline.
        foreach (var call in captured)
            _ = await Assert.That(call.Deadline).IsEqualTo(expectedDeadline);
    }

    /// <summary>Every exported cache operation sends the operation deadline as an absolute UTC call deadline.</summary>
    [Test]
    public async Task EveryOperationSendsUtcDeadline()
    {
        Func<ICache<string>, CancellationToken, ValueTask>[] operations =
        [
            static (cache, ct) => new ValueTask(cache.AddAsync("key-a", "value", null, ct)),
            static (cache, ct) => new ValueTask(cache.GetEntryAsync("key-a", ct)),
            static (cache, ct) => new ValueTask(cache.GetExpirationAsync("key-a", ct)),
            static (cache, ct) => new ValueTask(cache.GetOrAddAsync("key-a", static (_, _) => Task.FromResult<string?>("value"), null, ct)),
            static (cache, ct) => new ValueTask(cache.GetValueAsync("key-a", ct)),
            static (cache, ct) => new ValueTask(cache.RemoveAsync("key-a", ct)),
            static (cache, ct) => new ValueTask(cache.RemoveExpirationAsync("key-a", ct)),
            static (cache, ct) => new ValueTask(cache.SetAsync("key-a", "value", null, ct)),
            static (cache, ct) => new ValueTask(cache.TouchAsync("key-a", TimeSpan.FromMinutes(1), ct)),
            static (cache, ct) => new ValueTask(cache.TouchAsync("key-a", ClockStart.AddMinutes(1), ct)),
            static (cache, ct) => new ValueTask(cache.TryAddAsync("key-a", "value", null, ct)),
            static (cache, ct) => new ValueTask(cache.UpdateAsync("key-a", "value", ct)),
        ];

        foreach (var operation in operations)
        {
            await using var harness = new Harness("deadline-every-op", ShortDeadline, TransportMode.Succeed, TransportMode.Succeed);

            try
            {
                await operation(harness.Cache, CancellationToken.None);
            }
            catch (CacheConflictException)
            {
                // The scripted empty response may map to a conflict; only the captured call options matter here.
            }

            var captured = harness.AllCalls();
            _ = await Assert.That(captured.Count).IsGreaterThan(0);
            foreach (var call in captured)
            {
                var deadline = await Assert.That(call.Deadline).IsNotNull();
                _ = await Assert.That(deadline.Kind).IsEqualTo(DateTimeKind.Utc);
            }
        }
    }

    /// <summary>Two hung endpoints end with a deadline failure far below the per-attempt timeout.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task HungEndpointsFailWithDeadlineExceeded(CancellationToken cancellationToken)
    {
        await using var harness = new Harness("deadline-hung", ShortDeadline, TransportMode.Hang, TransportMode.Hang);

        var operation = GetAsync(harness.Cache, CancellationToken.None);
        _ = await Assert.That(await harness.FirstTransport.WaitForCallAsync()).IsTrue();
        var pending = !operation.IsCompleted;
        harness.Clock.Advance(ShortDeadline);
        var error = await AsyncAssert.ThrowsAsync<SquirixTransportException, bool>(operation, TimeSpan.FromSeconds(30), TimeProvider.System, cancellationToken);

        _ = await Assert.That(pending).IsTrue();
        _ = await Assert.That(error.StatusCode).IsEqualTo(CacheTransportStatusCode.DeadlineExceeded);
    }

    /// <summary>A mutation keeps one operation id across retries and endpoint failover.</summary>
    [Test]
    public async Task OperationIdStableAcrossRetries()
    {
        await using var harness = new Harness("deadline-opid", ShortDeadline, TransportMode.Unavailable, TransportMode.Succeed);

        await harness.Cache.SetAsync("key-a", "value", cancellationToken: CancellationToken.None);

        var captured = harness.AllCalls();
        _ = await Assert.That(captured.Count).IsGreaterThan(1);
        _ = await Assert.That(string.IsNullOrEmpty(captured[0].OperationId)).IsFalse();
        foreach (var call in captured)
            _ = await Assert.That(call.OperationId).IsEqualTo(captured[0].OperationId);
    }

    /// <summary>A call queued on a saturated peer fails with the deadline, not a raw cancellation.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task QueuedCallExpiresAsDeadlineExceeded(CancellationToken cancellationToken)
    {
        using var holderSource = new CancellationTokenSource();
        await using var harness = new Harness("deadline-queued", LongDeadline, TransportMode.Hang, TransportMode.Hang, 1, true);
        var queuedCache = harness.CreateCache(ShortDeadline);

        var holder = GetAsync(harness.Cache, holderSource.Token);
        _ = await Assert.That(await harness.FirstTransport.WaitForCallAsync()).IsTrue();
        var callsBeforeQueued = harness.FirstTransport.GetCalls().Count;

        // The queued call has its budget timer by the time it waits on the semaphore, so the fake clock expires it exactly at its deadline.
        var queued = GetAsync(queuedCache, CancellationToken.None);
        harness.Clock.Advance(ShortDeadline - TimeSpan.FromTicks(1));
        var pending = !queued.IsCompleted;
        harness.Clock.Advance(TimeSpan.FromTicks(1));

        var error = await AsyncAssert.ThrowsAsync<SquirixTransportException, bool>(new ValueTask<bool>(queued.AsTask()), CompletionBound, TimeProvider.System, cancellationToken);

        await holderSource.CancelAsync();
        _ = await AsyncAssert.ThrowsAnyAsync<OperationCanceledException, bool>(holder, TimeSpan.FromSeconds(30), TimeProvider.System, cancellationToken);

        _ = await Assert.That(pending).IsTrue();
        _ = await Assert.That(error.StatusCode).IsEqualTo(CacheTransportStatusCode.DeadlineExceeded);
        _ = await Assert.That(error.Status.Detail).IsEqualTo("Request deadline exceeded.");
        _ = await Assert.That(harness.FirstTransport.GetCalls().Count).IsEqualTo(callsBeforeQueued);
    }

    /// <summary>A gRPC deadline expiry that coincides with the budget is reported as budget expiry, not retried.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task WireDeadlineFirstRecordsBudgetMetric(CancellationToken cancellationToken)
    {
        var peer = $"deadline-grpc-{Guid.NewGuid():N}";
        using var sink = new MeasurementSink("Squirix");
        await using var harness = new Harness(peer, ShortDeadline, TransportMode.WireDeadline, TransportMode.WireDeadline, 64, true);

        var error = await AsyncAssert.ThrowsAsync<SquirixTransportException, bool>(
            GetAsync(harness.Cache, CancellationToken.None),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);

        _ = await Assert.That(error.StatusCode).IsEqualTo(CacheTransportStatusCode.DeadlineExceeded);
        _ = await Assert.That(error.Status.Detail).IsEqualTo("Request deadline exceeded.");
        _ = await Assert.That(harness.FirstTransport.GetCalls().Count).IsEqualTo(1);
        _ = await Assert.That(sink.HasEvent("squirix_rpc_timeouts_total", ("peer", peer), ("kind", "deadline_budget"))).IsTrue();
        _ = await Assert.That(sink.HasEvent("squirix_rpc_timeouts_total", ("peer", peer), ("kind", "deadline_exceeded"))).IsFalse();
    }

    private static async ValueTask<bool> GetAsync(RemoteCache<string> cache, CancellationToken cancellationToken)
    {
        _ = await cache.GetValueAsync("key-a", cancellationToken).ConfigureAwait(false);
        return true;
    }

    private sealed record CapturedCall(DateTime? Deadline, string OperationId);

    private sealed class Harness : IAsyncDisposable
    {
        private readonly BinaryCacheClient _firstClient;
        private readonly CallPolicy _policy;
        private readonly IClientPool _pool;
        private readonly BinaryCacheClient _secondClient;

        internal Harness(string peer, TimeSpan deadline, TransportMode first, TransportMode second, int maxConcurrentPerPeer = 64, bool singleEndpoint = false)
        {
            Clock = new FakeTimeProvider(ClockStart);
            FirstTransport = new ScriptedTransport(first, Clock);
            SecondTransport = new ScriptedTransport(second, Clock);
            _policy = new CallPolicy(Clock, LongPerAttempt, 3, TimeSpan.Zero, TimeSpan.Zero, maxConcurrentPerPeer, peer);
            SingleEndpoint = singleEndpoint;
            _firstClient = new BinaryCacheClient(new Uri("https://localhost"), null, null, FirstTransport.InvokeAsync);
            _secondClient = new BinaryCacheClient(new Uri("https://localhost"), null, null, SecondTransport.InvokeAsync);
            var expectations = IClientPool.Mock(MockBehavior.Strict);
            _ = expectations.ForNode(Arg.Any<string>()).Returns(nodeId => new NodeClient(
                string.Equals(nodeId, "node-0", StringComparison.Ordinal) ? _firstClient : _secondClient,
                _policy));
            _ = expectations.BeginDrain();
            _ = expectations.DisposeAsync().ReturnsAsync(ValueTask.CompletedTask);
            _pool = expectations.Object;
            Cache = CreateCache(deadline);
        }

        internal RemoteCache<string> Cache { get; }

        internal FakeTimeProvider Clock { get; }

        internal ScriptedTransport FirstTransport { get; }

        private ScriptedTransport SecondTransport { get; }

        private bool SingleEndpoint { get; }

        public async ValueTask DisposeAsync()
        {
            await _policy.DisposeAsync().ConfigureAwait(false);
            await _pool.DisposeAsync().ConfigureAwait(false);
            await _firstClient.DisposeAsync().ConfigureAwait(false);
            await _secondClient.DisposeAsync().ConfigureAwait(false);
            FirstTransport.Dispose();
            SecondTransport.Dispose();
        }

        internal List<CapturedCall> AllCalls() => [.. FirstTransport.GetCalls(), .. SecondTransport.GetCalls()];

        internal RemoteCache<string> CreateCache(TimeSpan deadline)
        {
            string[] nodes = SingleEndpoint ? ["node-0"] : ["node-0", "node-1"];
            return new RemoteCache<string>("demo", new EndpointFailover(nodes, "node-0", deadline, Clock), _pool, RemoteClientSessionFactory.CreateSerializer());
        }
    }

    /// <summary>A unary transport that scripts one answer per mode, records the deadline and operation id of every call, and lets the fake clock end a stalled transport deadline.</summary>
    private sealed class ScriptedTransport : IDisposable
    {
        private readonly ConcurrentQueue<CapturedCall> _calls = new();
        private readonly FakeTimeProvider _clock;
        private readonly SemaphoreSlim _firstCall = new(0);
        private readonly TransportMode _mode;

        internal ScriptedTransport(TransportMode mode, FakeTimeProvider clock)
        {
            _mode = mode;
            _clock = clock;
        }

        internal Func<BinaryOperation, WireMessage, IWireParser, BinaryCallOptions, Task<WireMessage>> InvokeAsync => HandleAsync;

        public void Dispose() => _firstCall.Dispose();

        internal List<CapturedCall> GetCalls() => [.. _calls];

        internal Task<bool> WaitForCallAsync() => _firstCall.WaitAsync(CompletionBound, CancellationToken.None);

        private static string ExtractOperationId<TRequest>(TRequest request) => request switch
        {
            SetEntryAsyncRequest set => set.OperationId,
            _ => string.Empty,
        };

        private void FailAtDeadline<TResponse>(TaskCompletionSource<TResponse> completion, DateTime deadlineUtc)
        {
            // Fail only once the wall clock reached the deadline: move the fake clock there first.
            var remaining = deadlineUtc - _clock.GetUtcNow().UtcDateTime;
            if (remaining > TimeSpan.Zero)
                _clock.Advance(remaining);

            _ = completion.TrySetException(new SquirixTransportException(new CallStatus(CacheTransportStatusCode.DeadlineExceeded, "Deadline Exceeded")));
        }

        private Task<WireMessage> HandleAsync(BinaryOperation operation, WireMessage request, IWireParser parser, BinaryCallOptions options)
        {
            _calls.Enqueue(new CapturedCall(options.Deadline, ExtractOperationId(request)));
            _ = _firstCall.Release();

            var completion = new TaskCompletionSource<WireMessage>(TaskCreationOptions.RunContinuationsAsynchronously);
            switch (_mode)
            {
                case TransportMode.Hang:
                    _ = options.CancellationToken.Register(() => completion.TrySetCanceled(options.CancellationToken));
                    break;
                case TransportMode.WireDeadline:
                    FailAtDeadline(completion, options.Deadline);
                    break;
                case TransportMode.Unavailable:
                    completion.SetException(new SquirixTransportException(new CallStatus(CacheTransportStatusCode.Unavailable, "endpoint down")));
                    break;
                case TransportMode.Succeed:
                    completion.SetResult(parser.ParseFrom([]));
                    break;
                default:
                    throw new InvalidOperationException($"Unsupported transport mode {_mode} for {operation}.");
            }

            return completion.Task;
        }
    }
}
