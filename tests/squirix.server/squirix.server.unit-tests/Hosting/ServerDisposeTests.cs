using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Clustering;
using Squirix.Server.Composition;
using Squirix.Server.Logging;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Hosting;

/// <summary>Verifies that disposing the server application handle stops the host before disposing it.</summary>
public sealed class ServerDisposeTests
{
    private const int HostStopFailedEventId = 3017;

    /// <summary>A standalone host has no dynamic catalog and its management handle follows the server lifetime.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task ManagementFollowsServerLifetime(CancellationToken token)
    {
        var handle = await StartHandleAsync(new ShutdownProbe(), null);
        var cluster = new Clustering.Cluster(handle);
        await using (handle)
        {
            _ = await Assert.That(cluster.Capabilities.SupportsDynamicCluster).IsFalse();
            var page = await cluster.GetNodesAsync(cancellationToken: token);
            _ = await Assert.That(page.Status).IsEqualTo(ReadStatus.DynamicClusterDisabled);
            _ = await Assert.That(page.IsSuccess).IsFalse();
            var result = await cluster.GetTopologyAsync(cancellationToken: token);
            _ = await Assert.That(result.Status).IsEqualTo(ReadStatus.DynamicClusterDisabled);
            _ = await Assert.That(result.Topology).IsNull();
            _ = await NodeAsyncAssert.ThrowsAsync<OperationCanceledException>(
                cluster.GetTopologyAsync(cancellationToken: new CancellationToken(true)),
                TimeSpan.FromSeconds(5),
                TimeProvider.System,
                token);
        }

        _ = await NodeAsyncAssert.ThrowsAsync<ObjectDisposedException>(
            cluster.GetTopologyAsync(cancellationToken: token),
            TimeSpan.FromSeconds(5),
            TimeProvider.System,
            token);
    }

    /// <summary>A container disposal failure reaches the first and every later caller.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ContainerDisposeFailureReachesAllCallers(CancellationToken cancellationToken)
    {
        var probe = new ShutdownProbe { ThrowOnDependencyDispose = true };
        var handle = await StartHandleAsync(probe, null);

        var first = DisposeAsTaskAsync(handle);
        var second = DisposeAsTaskAsync(handle);

        _ = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException>(first, TimeSpan.FromSeconds(30), TimeProvider.System, cancellationToken);
        _ = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException>(second, TimeSpan.FromSeconds(30), TimeProvider.System, cancellationToken);
        _ = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException>(DisposeAsTaskAsync(handle), TimeSpan.FromSeconds(30), TimeProvider.System, cancellationToken);
    }

    /// <summary>Repeated and concurrent disposal stops the host exactly once and never throws.</summary>
    [Test]
    public async Task DisposeIsIdempotentAndConcurrentSafe()
    {
        var probe = new ShutdownProbe();
        var handle = await StartHandleAsync(probe, null);

        var first = DisposeAsTaskAsync(handle);
        var second = DisposeAsTaskAsync(handle);
        var third = DisposeAsTaskAsync(handle);
        await Task.WhenAll(first, second, third);
        await DisposeAsTaskAsync(handle);

        _ = await Assert.That(probe.StopCalls).IsEqualTo(1);
    }

    /// <summary>A failing hosted service stop is logged as an error and the host is still disposed.</summary>
    [Test]
    public async Task DisposeLogsStopFailureAndDisposesHost()
    {
        var probe = new ShutdownProbe { ThrowOnStop = true };
        var log = new EventRecordingLogger();
        var handle = await StartHandleAsync(probe, log);

        await DisposeAsTaskAsync(handle);

        var entry = log.Find(HostStopFailedEventId);

        _ = await Assert.That(entry?.Level).IsEqualTo(ServerLogLevel.Error);
        _ = await Assert.That(entry?.Cause).IsNotNull();
        _ = await Assert.That(probe.StopCalls).IsEqualTo(1);
        _ = await Assert.That(probe.DependencyDisposedAtStop).IsFalse();
        _ = await Assert.That(probe.DependencyDisposed).IsTrue();
    }

    /// <summary>Hosted services stop while their dependencies are still alive.</summary>
    [Test]
    public async Task DisposeStopsHostBeforeContainerDispose()
    {
        var probe = new ShutdownProbe();
        var handle = await StartHandleAsync(probe, null);

        await DisposeAsTaskAsync(handle);

        _ = await Assert.That(probe.StopCalls).IsEqualTo(1);
        _ = await Assert.That(probe.DependencyDisposedAtStop).IsFalse();
        _ = await Assert.That(probe.DependencyDisposed).IsTrue();
    }

    /// <summary>Later and concurrent callers wait for the first disposal to finish.</summary>
    [Test]
    public async Task LaterCallersWaitForFirstDisposal()
    {
        var probe = new ShutdownProbe { StopGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously) };
        var handle = await StartHandleAsync(probe, null);

        var first = DisposeAsTaskAsync(handle);
        await probe.WaitForStopAsync();
        var second = DisposeAsTaskAsync(handle);
        var third = DisposeAsTaskAsync(handle);

        _ = await Assert.That(first.IsCompleted).IsFalse();
        _ = await Assert.That(second.IsCompleted).IsFalse();
        _ = await Assert.That(third.IsCompleted).IsFalse();

        probe.StopGate.SetResult();
        await Task.WhenAll(first, second, third);

        _ = await Assert.That(probe.DependencyDisposed).IsTrue();
        _ = await Assert.That(probe.StopCalls).IsEqualTo(1);
    }

    /// <summary>A failing shutdown subscriber cannot prevent services from stopping or the journal from draining.</summary>
    [Test]
    public async Task SubscriberFailurePreservesJournalDrain()
    {
        var probe = new ShutdownProbe();
        var log = new EventRecordingLogger();
        var stopsAtDrain = -1;
        var handle = await StartHandleAsync(
            probe,
            log,
            () =>
            {
                stopsAtDrain = probe.StopCalls;
                return ValueTask.CompletedTask;
            });
        await using var subscriber = handle.ApplicationStopping.Register(static () => throw new InvalidOperationException("subscriber failed"));

        await handle.DisposeAsync();

        _ = await Assert.That(stopsAtDrain).IsEqualTo(1);
        _ = await Assert.That(probe.DependencyDisposed).IsTrue();
        _ = await Assert.That(log.Find(3091)?.Cause).IsTypeOf<AggregateException>();
    }

    private static Task DisposeAsTaskAsync(SquirixServer.ApplicationHandle handle) => handle.DisposeAsync().AsTask();

    private static async Task<SquirixServer.ApplicationHandle> StartHandleAsync(ShutdownProbe probe, EventRecordingLogger? log, Func<ValueTask>? drain = null)
    {
        var services = new NodeServices();
        _ = services.Own<IServerLoggerFactory>(_ => log == null ? NullLoggerFactory.Instance : new FixedLoggerFactory(log));

        _ = services.Own(_ => new ProbeDependency(probe));
        _ = services.Own<INodeService>(serviceProvider => new ProbeHostedService(probe, serviceProvider.Require<ProbeDependency>()));
        if (drain != null)
            _ = services.RunService(_ => new JournalStopService(drain));
        var app = ServerApplication.Build(services);
        await app.StartAsync(CancellationToken.None);
        return new SquirixServer.ApplicationHandle(app);
    }

    private sealed class ProbeDependency : IDisposable
    {
        private readonly ShutdownProbe _probe;

        internal ProbeDependency(ShutdownProbe probe)
        {
            _probe = probe;
        }

        internal bool IsDisposed => _probe.DependencyDisposed;

        public void Dispose()
        {
            _probe.DependencyDisposed = true;
            if (_probe.ThrowOnDependencyDispose)
                Fail();
        }

        private static void Fail() => throw new InvalidOperationException("Probe dependency dispose failure.");
    }

    private sealed class ProbeHostedService : INodeService
    {
        private readonly ProbeDependency _dependency;
        private readonly ShutdownProbe _probe;

        internal ProbeHostedService(ShutdownProbe probe, ProbeDependency dependency)
        {
            _probe = probe;
            _dependency = dependency;
        }

        public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public async Task StopAsync(CancellationToken cancellationToken)
        {
            _probe.RecordStop(_dependency.IsDisposed);
            if (_probe.StopGate != null)
                await _probe.StopGate.Task.WaitAsync(cancellationToken).ConfigureAwait(false);

            if (_probe.ThrowOnStop)
                throw new InvalidOperationException("Probe stop failure.");
        }
    }

    private sealed class ShutdownProbe
    {
        private volatile bool _dependencyDisposed;
        private volatile bool _dependencyDisposedAtStop;
        private int _stopCalls;

        internal bool DependencyDisposed
        {
            get => _dependencyDisposed;
            set => _dependencyDisposed = value;
        }

        internal bool DependencyDisposedAtStop => _dependencyDisposedAtStop;

        internal int StopCalls => Volatile.Read(ref _stopCalls);

        internal TaskCompletionSource? StopGate { get; init; }

        internal bool ThrowOnDependencyDispose { get; init; }

        internal bool ThrowOnStop { get; init; }

        private TaskCompletionSource StopEntered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal void RecordStop(bool dependencyDisposed)
        {
            _dependencyDisposedAtStop = dependencyDisposed;
            _ = Interlocked.Increment(ref _stopCalls);
            _ = StopEntered.TrySetResult();
        }

        internal Task WaitForStopAsync() => StopEntered.Task;
    }
}
