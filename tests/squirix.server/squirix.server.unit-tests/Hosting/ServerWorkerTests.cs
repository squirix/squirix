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
        return;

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
        using var releaseLog = new ManualResetEventSlim();
        var log = new BlockingLogger(releaseLog);
        var drained = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var app = BuildApplyingNode(clock, log, drained);
        var worker = app.Services.Require<ApplyingWorker>();
        var store = app.Services.Require<Store>();
        await app.StartAsync(token);
        await worker.Entered.Task.WaitAsync(token);
        IAsyncDisposable owner = graceful ? new SquirixServer.ApplicationHandle(app) : app;
        var closing = owner.DisposeAsync().AsTask();
        var advance = Task.CompletedTask;
        try
        {
            await worker.Stopping.Task.WaitAsync(TimeSpan.FromSeconds(5), TimeProvider.System, token);
            clock.Advance(TimeSpan.FromSeconds(29));
            _ = await Assert.That(closing.IsCompleted).IsFalse();
            advance = ReachDeadlineAsync(clock);
            await log.Recording.WhenLoggedAsync(3100).WaitAsync(TimeSpan.FromSeconds(5), TimeProvider.System, token);
            await closing.WaitAsync(TimeSpan.FromSeconds(5), TimeProvider.System, token);
            _ = await Assert.That(log.Recording.Find(3100)?.Level).IsEqualTo(ServerLogLevel.Error);
            _ = await Assert.That(store.Disposed).IsFalse();
            _ = await Assert.That(drained.Task.IsCompleted).IsFalse();
        }
        finally
        {
            releaseLog.Set();
            _ = worker.Release.TrySetResult();
            await advance.WaitAsync(token);
            await store.Released.Task.WaitAsync(TimeSpan.FromSeconds(5), TimeProvider.System, token);
        }

        _ = await Assert.That(worker.Applied).IsTrue();
        _ = await Assert.That(drained.Task.IsCompletedSuccessfully).IsEqualTo(graceful);
        if (graceful)
            _ = await Assert.That(await drained.Task.WaitAsync(token)).IsTrue();
    }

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
        await using var registration = app.Services.Require<INodeLifetime>().ApplicationStopping.Register(static state => (state as TaskCompletionSource)!.SetResult(), stopped);

        release.SetResult();
        await stopped.Task.WaitAsync(TimeSpan.FromSeconds(10), TimeProvider.System, cancellationToken);
        await app.StopAsync(cancellationToken);

        _ = await Assert.That(log.Find(3090)?.Cause).IsSameReferenceAs(failure);
    }

    private static ServerApplication BuildApplyingNode(TimeProvider clock, IServerLogger log, TaskCompletionSource<bool> drained)
    {
        var components = new NodeServices();
        _ = components.Use(clock);
        _ = components.Own<IServerLoggerFactory>(_ => new FixedLoggerFactory(log));
        _ = components.Own(static _ => new Store());
        _ = components.Own(static provider => new ApplyingWorker(provider.Require<Store>()));
        _ = components.RunService(static provider => provider.Require<ApplyingWorker>());
        _ = components.RunService(provider =>
        {
            var applying = provider.Require<ApplyingWorker>();
            return new JournalStopService(() =>
            {
                drained.SetResult(applying.Applied);
                return ValueTask.CompletedTask;
            });
        });
        return ServerApplication.Build(components);
    }

    private static async Task ReachDeadlineAsync(FakeTimeProvider clock)
    {
        // Advancing the clock invokes the blocking log sink synchronously.
        await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);
        clock.Advance(TimeSpan.FromSeconds(1));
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
            await using var registration = stoppingToken.Register(static state => (state as TaskCompletionSource)!.SetResult(), Stopping);
            Entered.SetResult();
            await Release.Task.ConfigureAwait(false);
            ObjectDisposedException.ThrowIf(_store.Disposed, _store);
            Applied = true;
        }
    }

    private sealed class BlockingLogger : IServerLogger
    {
        private readonly ManualResetEventSlim _release;

        internal BlockingLogger(ManualResetEventSlim release)
        {
            _release = release;
        }

        internal EventRecordingLogger Recording { get; } = new();

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull => null;

        public bool IsEnabled(ServerLogLevel logLevel) => true;

        public void Log<TState>(ServerLogLevel logLevel, ServerLogEventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            Recording.Log(logLevel, eventId, state, exception, formatter);
            if (logLevel == ServerLogLevel.Error)
                _release.Wait();
        }
    }

    private sealed class FaultingWorker : NodeWorkerBase
    {
        private readonly Exception _failure;
        private readonly Task _release;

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
}
