using System;
using System.Collections.Generic;
using System.Runtime.InteropServices;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Composition;
using Squirix.Server.Logging;
using Squirix.Server.Node.Services;
using Squirix.Server.Threading;
using Squirix.Server.Utils;

namespace Squirix.Server.Node.Hosting;

/// <summary>Runs node services in registration order and drains them before closing their storage.</summary>
internal sealed class ServerApplication : IAsyncDisposable
{
    private static readonly TimeSpan StopBudget = TimeSpan.FromSeconds(30);
    private readonly TimeProvider _clock;
    private readonly IDisposable? _configuration;
    private readonly TaskCompletionSource _disposed = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly ServerLifetime _lifetime;
    private readonly bool _listenForSignals;
    private readonly IServerLogger<ServerApplication> _logger;
    private readonly IAsyncDisposable _owner;
    private readonly List<PosixSignalRegistration> _signals = [];
    private readonly List<INodeService> _started = [];
    private readonly TaskCompletionSource _stopped = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource<bool> _withinBudget = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly List<Task> _workers = [];
    private int _disposeStarted;
    private int _stopStarted;

    private ServerApplication(IServiceProvider services, IAsyncDisposable owner, ServerLifetime lifetime, IDisposable? configuration, bool listenForSignals)
    {
        Services = services;
        _configuration = configuration;
        _clock = services.Require<TimeProvider>();
        _owner = owner;
        _listenForSignals = listenForSignals;
        _lifetime = lifetime;
        _logger = services.Require<IServerLoggerFactory>().CreateLogger<ServerApplication>();
    }

    internal IServiceProvider Services { get; }

    public ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposeStarted, 1) == 0)
            _ = RunDisposeAsync();

        return new ValueTask(_disposed.Task);
    }

    internal static ServerApplication Build(NodeServices services, IDisposable? configuration = null)
    {
        services.UseDefault(TimeProvider.System);
        _ = services.Own(static sp => new ServerLifetime(sp.Require<IServerLoggerFactory>().CreateLogger<ServerLifetime>()));
        _ = services.Own<INodeLifetime>(static provider => provider.Require<ServerLifetime>());
        var provider = new NodeProvider(services);
        return FromProvider(provider, configuration, true);
    }

    internal static ServerApplication FromProvider<T>(T provider, IDisposable? configuration = null, bool listenForSignals = false)
        where T : class, IServiceProvider, IAsyncDisposable => new(provider, provider, provider.Require<ServerLifetime>(), configuration, listenForSignals);

    internal async Task StartAsync(CancellationToken cancellationToken)
    {
        using var startup = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, _lifetime.ApplicationStopping);
        if (_listenForSignals)
        {
            foreach (var signal in new[] { PosixSignal.SIGINT, PosixSignal.SIGQUIT, PosixSignal.SIGTERM })
                _signals.Add(PosixSignalRegistration.Create(signal, OnSignal));
        }

        foreach (var service in Services.All<INodeService>())
        {
            startup.Token.ThrowIfCancellationRequested();

            // A start can acquire resources and then throw. Include that service in rollback.
            _started.Add(service);
            await service.StartAsync(startup.Token).ConfigureAwait(false);
            if (service is NodeWorkerBase worker)
                TrackWorker(worker);
        }

        startup.Token.ThrowIfCancellationRequested();
        await _lifetime.StartedAsync().ConfigureAwait(false);
    }

    internal async Task StopAsync(CancellationToken cancellationToken)
    {
        if (!await StopWithinBudgetAsync(cancellationToken).ConfigureAwait(false))
            throw new TimeoutException("Node shutdown exceeded the worker stop budget.");
    }

    internal async Task<bool> StopWithinBudgetAsync(CancellationToken cancellationToken)
    {
        if (Interlocked.Exchange(ref _stopStarted, 1) == 0)
            _ = RunStopAsync(true, cancellationToken);

        if (!await _withinBudget.Task.WaitAsync(CancellationToken.None).ConfigureAwait(false))
            return false;

        await _stopped.Task.WaitAsync(CancellationToken.None).ConfigureAwait(false);
        return true;
    }

    private async Task DisposeCoreAsync()
    {
        for (var index = 0; index < _signals.Count; index++)
            _signals[index].Dispose();

        var direct = Interlocked.Exchange(ref _stopStarted, 1) == 0;
        if (direct)
            _ = RunStopAsync(false, CancellationToken.None);

        var timely = await _withinBudget.Task.WaitAsync(CancellationToken.None).ConfigureAwait(false);
        if (!timely)
            _disposed.SetResult();

        try
        {
            // Explicit StopAsync reports timely failures. Deferred failures belong to this continuation.
            var options = direct || !timely ? ConfigureAwaitOptions.None : ConfigureAwaitOptions.SuppressThrowing;
            await _stopped.Task.WaitAsync(CancellationToken.None).ConfigureAwait(options);
        }
        finally
        {
            await ReleaseAsync().ConfigureAwait(false);
        }
    }

    private async Task DrainJournalsAsync(List<Exception> failures)
    {
        // The journal has its own flush budget after all writers have stopped.
        for (var index = _started.Count - 1; index >= 0; index--)
        {
            if (_started[index] is not JournalStopService lifecycle)
                continue;

            try
            {
                await lifecycle.DrainAsync().ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                failures.Add(ex);
            }
        }
    }

    private async Task ObserveWorkerAsync(NodeWorkerBase worker, CancellationToken stopping)
    {
        try
        {
#pragma warning disable VSTHRD003 // The background service owns its worker task. It runs on the thread pool.
            await worker.ExecuteTask!.ConfigureAwait(false);
#pragma warning restore VSTHRD003
        }
        catch (OperationCanceledException) when (stopping.IsCancellationRequested)
        {
            // The service observed its shutdown token.
        }
        catch (Exception ex)
        {
            try
            {
                DiagnosticsLog.ServerWorkerFailed(_logger, worker.GetType().Name, ex);
            }
            finally
            {
                _lifetime.StopApplication();
            }
        }
    }

    private void OnSignal(PosixSignalContext context)
    {
        context.Cancel = true;
        _lifetime.StopApplication();
    }

    private void OnTimeout()
    {
        _ = _withinBudget.TrySetResult(false);
        _ = Isolated.Run(_logger, static logger => ShutdownLog.WorkerShutdownTimeout(logger));
    }

    private async Task ReleaseAsync()
    {
        try
        {
            await _owner.DisposeAsync().ConfigureAwait(false);
        }
        finally
        {
            _configuration?.Dispose();
        }
    }

    private async Task RunDisposeAsync()
    {
        try
        {
            await DisposeCoreAsync().ConfigureAwait(false);
            _ = _disposed.TrySetResult();
        }
        catch (Exception ex)
        {
            if (!_disposed.TrySetException(ex))
                _ = Isolated.Run((_logger, ex), static state => ShutdownLog.DeferredReleaseFailed(state._logger, state.ex));
        }
    }

    private async Task RunStopAsync(bool graceful, CancellationToken token)
    {
        try
        {
            var failures = new List<Exception>();
            using (var deadline = new CancellationTokenSource(StopBudget, _clock))
            using (var budget = CancellationTokenSource.CreateLinkedTokenSource(token, deadline.Token))
            {
                await using var alarm = deadline.Token.Register(OnTimeout).ConfigureAwait(false);
                await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);
                _lifetime.StopApplication();
                if (graceful)
                    await StopServicesAsync(failures, budget.Token).ConfigureAwait(false);
                else
                    await StopWorkersAsync(failures).ConfigureAwait(false);

                // Cancellation can end a service's wait before its last committed apply has finished.
                await Task.WhenAll(_workers).ConfigureAwait(false);
            }

            if (graceful)
                await DrainJournalsAsync(failures).ConfigureAwait(false);

            if (failures.Count > 0)
                throw new AggregateException(failures);

            _stopped.SetResult();
        }
        catch (Exception ex)
        {
            _stopped.SetException(ex);
        }
        finally
        {
            _ = _withinBudget.TrySetResult(true);
        }
    }

    private async Task StopServicesAsync(List<Exception> failures, CancellationToken token)
    {
        for (var index = _started.Count - 1; index >= 0; index--)
        {
            try
            {
                await _started[index].StopAsync(token).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                failures.Add(ex);
            }
        }
    }

    private async Task StopWorkersAsync(List<Exception> failures)
    {
        var pending = new List<Task>();
        foreach (var service in CollectionsMarshal.AsSpan(_started))
        {
            if (service is NodeWorkerBase { ExecuteTask.IsCompleted: false } worker)
                pending.Add(worker.StopAsync(CancellationToken.None));
        }

        try
        {
            await Task.WhenAll(pending).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            failures.Add(ex);
        }
    }

    private void TrackWorker(NodeWorkerBase worker)
    {
        if (worker.ExecuteTask != null)
            _workers.Add(ObserveWorkerAsync(worker, _lifetime.ApplicationStopping));
    }
}
