using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Composition;
using Squirix.Server.Logging;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.UnitTests.Support;
using Squirix.Testing;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Hosting;

/// <summary>Exercises supervision of a running node service.</summary>
public sealed class ServerWorkerTests
{
    /// <summary>A worker failure logs its original cause and requests shutdown, including cancellation the node did not request.</summary>
    /// <param name="unexpectedCancellation">Whether the worker reports unexpected cancellation.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task WorkerFailureRequestsShutdown(bool unexpectedCancellation, CancellationToken cancellationToken)
    {
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Exception failure = unexpectedCancellation ? new OperationCanceledException("worker cancelled") : new InvalidOperationException("worker failed");
        var log = new EventRecordingLogger();
        var components = new NodeServices();
        _ = components.Own<IServerLoggerFactory>(_ => new FixedLoggerFactory(log));
        _ = components.RunService(_ => new FaultingWorker(release.Task, failure));
        await using var app = ServerApplication.Build(components);
        await app.StartAsync(cancellationToken);
        var stopped = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var registration = app.Services.Require<INodeLifetime>().ApplicationStopping.Register(stopped.SetResult);

        release.SetResult();
        await stopped.Task.WaitAsync(TimeSpan.FromSeconds(10), TimeProvider.System, cancellationToken);
        await app.StopAsync(cancellationToken);

        _ = await Assert.That(log.Find(3090)?.Cause).IsSameReferenceAs(failure);
    }

    /// <summary>Direct disposal must let an in-flight apply finish before releasing its store.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task DisposalWaitsForInFlightApply(CancellationToken cancellationToken)
    {
        var components = new NodeServices();
        _ = components.Own<IServerLoggerFactory>(static _ => new FixedLoggerFactory(new EventRecordingLogger()));
        _ = components.Own(static _ => new Store());
        _ = components.Own(static provider => new ApplyingWorker(provider.Require<Store>()));
        _ = components.RunService(static provider => provider.Require<ApplyingWorker>());
        var app = ServerApplication.Build(components);
        var worker = app.Services.Require<ApplyingWorker>();
        var store = app.Services.Require<Store>();
        await app.StartAsync(cancellationToken);
        await worker.Entered.Task.WaitAsync(cancellationToken);

        var closing = CloseAsync(app);
        var concurrent = CloseAsync(app);
        try
        {
            await worker.Stopping.Task.WaitAsync(TimeSpan.FromSeconds(5), TimeProvider.System, cancellationToken);
            _ = await Assert.That(store.Disposed).IsFalse();
            _ = await Assert.That(closing.IsCompleted).IsFalse();
            _ = await Assert.That(concurrent.IsCompleted).IsFalse();
        }
        finally
        {
            _ = worker.Release.TrySetResult();
            await Task.WhenAll(closing, concurrent).WaitAsync(cancellationToken);
        }

        _ = await Assert.That(worker.Applied).IsTrue();
        _ = await Assert.That(store.Disposed).IsTrue();

        static Task CloseAsync(ServerApplication host)
        {
            return host.DisposeAsync().AsTask();
        }
    }

    /// <summary>One deadline bounds callers without closing the journal or store under a delayed apply.</summary>
    /// <param name="graceful">Whether the public handle stops the node before disposal.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task TimeoutDefersStorageRelease(bool graceful, CancellationToken token)
    {
        var clock = new FakeTimeProvider();
        var log = new EventRecordingLogger();
        var components = new NodeServices();
        _ = components.Use<TimeProvider>(clock);
        _ = components.Own<IServerLoggerFactory>(_ => new FixedLoggerFactory(log));
        _ = components.Own(static _ => new Store());
        _ = components.Own(static provider => new ApplyingWorker(provider.Require<Store>()));
        _ = components.RunService(static provider => provider.Require<ApplyingWorker>());
        var drained = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        _ = components.RunService(provider =>
        {
            var applying = provider.Require<ApplyingWorker>();
            return new JournalStopService(() =>
            {
                drained.SetResult(applying.Applied);
                return ValueTask.CompletedTask;
            });
        });
        var app = ServerApplication.Build(components);
        var worker = app.Services.Require<ApplyingWorker>();
        var store = app.Services.Require<Store>();
        await app.StartAsync(token);
        await worker.Entered.Task.WaitAsync(token);
        IAsyncDisposable owner = graceful ? new SquirixServer.ApplicationHandle(app) : app;
        var closing = owner.DisposeAsync().AsTask();
        try
        {
            await worker.Stopping.Task.WaitAsync(TimeSpan.FromSeconds(5), TimeProvider.System, token);
            clock.Advance(TimeSpan.FromSeconds(29));
            _ = await Assert.That(closing.IsCompleted).IsFalse();
            clock.Advance(TimeSpan.FromSeconds(1));
            await closing.WaitAsync(TimeSpan.FromSeconds(5), TimeProvider.System, token);
            _ = await Assert.That(log.Find(3100)?.Level).IsEqualTo(ServerLogLevel.Error);
            _ = await Assert.That(store.Disposed).IsFalse();
            _ = await Assert.That(drained.Task.IsCompleted).IsFalse();
        }
        finally
        {
            _ = worker.Release.TrySetResult();
            await store.Released.Task.WaitAsync(TimeSpan.FromSeconds(5), TimeProvider.System, token);
        }

        _ = await Assert.That(worker.Applied).IsTrue();
        _ = await Assert.That(drained.Task.IsCompletedSuccessfully).IsEqualTo(graceful);
        if (graceful)
            _ = await Assert.That(await drained.Task.WaitAsync(token)).IsTrue();
    }

    private sealed class Store : IDisposable
    {
        internal bool Disposed { get; private set; }

        internal TaskCompletionSource Released { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public void Dispose()
        {
            Disposed = true;
            Released.SetResult();
        }
    }

    private sealed class ApplyingWorker : NodeWorkerBase
    {
        private readonly Store _store;

        internal ApplyingWorker(Store store)
        {
            _store = store;
        }

        internal bool Applied { get; private set; }

        internal TaskCompletionSource Entered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal TaskCompletionSource Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal TaskCompletionSource Stopping { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            await using var registration = stoppingToken.Register(Stopping.SetResult);
            Entered.SetResult();
            await Release.Task.ConfigureAwait(false);
            ObjectDisposedException.ThrowIf(_store.Disposed, _store);
            Applied = true;
        }
    }

    private sealed class FaultingWorker : NodeWorkerBase
    {
        private readonly Task _release;
        private readonly Exception _failure;

        internal FaultingWorker(Task release, Exception failure)
        {
            _release = release;
            _failure = failure;
        }

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            await _release.WaitAsync(stoppingToken).ConfigureAwait(false);
            throw _failure;
        }
    }
}
