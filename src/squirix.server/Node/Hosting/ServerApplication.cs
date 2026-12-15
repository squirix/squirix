using System;
using System.Collections.Generic;
using System.Runtime.InteropServices;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Composition;
using Squirix.Server.Logging;
using Squirix.Server.Node.Services;
using Squirix.Server.Utils;

namespace Squirix.Server.Node.Hosting;

/// <summary>Runs node services in registration order and drains them before closing their storage.</summary>
internal sealed class ServerApplication : IAsyncDisposable
{
    private readonly IDisposable? _configuration;
    private readonly TaskCompletionSource _disposed = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly ServerLifetime _lifetime;
    private readonly bool _listenForSignals;
    private readonly IServerLogger<ServerApplication> _logger;
    private readonly IAsyncDisposable _owner;
    private readonly List<PosixSignalRegistration> _signals = [];
    private readonly List<INodeService> _started = [];
    private readonly List<Task> _workers = [];
    private int _disposeStarted;

    private ServerApplication(IServiceProvider services, IAsyncDisposable owner, ServerLifetime lifetime, IDisposable? configuration, bool listenForSignals)
    {
        Services = services;
        _configuration = configuration;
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
        using var budget = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        budget.CancelAfter(TimeSpan.FromSeconds(30));
        var failures = new List<Exception>();
        _lifetime.StopApplication();
        for (var index = _started.Count - 1; index >= 0; index--)
        {
            try
            {
                await _started[index].StopAsync(budget.Token).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                failures.Add(ex);
            }
        }

        // The journal uses its own flush budget after the listeners and all writers have stopped.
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

        await Task.WhenAll(_workers).WaitAsync(budget.Token).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        if (failures.Count > 0)
            throw new AggregateException(failures);
    }

    private async Task RunDisposeAsync()
    {
        try
        {
            await DisposeCoreAsync().ConfigureAwait(false);
            _disposed.SetResult();
        }
        catch (Exception ex)
        {
            _disposed.SetException(ex);
        }
    }

    private async Task DisposeCoreAsync()
    {
        for (var index = 0; index < _signals.Count; index++)
            _signals[index].Dispose();

        try
        {
            // Direct disposal skips graceful stop. Cancel every worker before waiting for any
            // of them so a committed apply can finish while its journal and store are alive.
            _lifetime.StopApplication();
            List<Task>? pending = null;
            foreach (var service in CollectionsMarshal.AsSpan(_started))
            {
                if (service is NodeWorkerBase { ExecuteTask.IsCompleted: false } worker)
                    (pending ??= []).Add(worker.StopAsync(CancellationToken.None));
            }

            if (pending != null)
            {
                // A cancellation callback may fault StopAsync before the worker has exited.
                pending.AddRange(_workers);
                await Task.WhenAll(pending).ConfigureAwait(false);
            }
        }
        finally
        {
            await ReleaseAsync().ConfigureAwait(false);
        }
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

    private void TrackWorker(NodeWorkerBase worker)
    {
        if (worker.ExecuteTask != null)
            _workers.Add(ObserveWorkerAsync(worker, _lifetime.ApplicationStopping));
    }
}
