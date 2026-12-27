using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Attributes;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Composition;
using Squirix.Server.Logging;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.Threading;
using Squirix.Server.Utils;

namespace Squirix.Server;

/// <summary>Starts a native Squirix server and owns its lifetime.</summary>
[Immutable]
public sealed class SquirixServer : IAsyncDisposable
{
    private readonly ApplicationHandle _handle;

    internal SquirixServer(ApplicationHandle handle)
    {
        ArgumentNullException.ThrowIfNull(handle);
        _handle = handle;
        Cluster = new ClusterManagement(handle);
    }

    /// <summary>Gets the signal raised when the host receives a shutdown request.</summary>
    public CancellationToken ApplicationStopping => _handle.ApplicationStopping;

    /// <summary>Gets the cluster management facade owned by this running server.</summary>
    public ClusterManagement Cluster { get; }

    /// <summary>Gets the bound HTTP or HTTPS address of the management listener.</summary>
    public Uri ManagementUri => _handle.ManagementUri;

    /// <summary>Gets the bound RESP address, or <see langword="null" /> when the listener is disabled.</summary>
    public Uri? RespUri => _handle.RespUri;

    /// <summary>Starts the Squirix server host runtime using discovered settings or ephemeral defaults.</summary>
    /// <param name="cancellationToken">Cancellation token for server startup.</param>
    /// <returns>A server host lifetime handle.</returns>
    /// <exception cref="PlatformNotSupportedException">Thrown on Linux or macOS when the .NET 10 runtime is older than 10.0.15.</exception>
    public static ValueTask<SquirixServer> StartAsync(CancellationToken cancellationToken = default) => StartAsync(configure: null, cancellationToken);

    /// <summary>Starts a standalone cache or a member of a dynamic cluster.</summary>
    /// <param name="options">Node settings for this instance.</param>
    /// <param name="cancellationToken">Cancels startup.</param>
    /// <returns>The running node.</returns>
    /// <exception cref="PlatformNotSupportedException">The runtime does not provide the required flush guarantees.</exception>
    /// <exception cref="ArgumentException">The node configuration is invalid or specifies a legacy ring.</exception>
    public static async ValueTask<SquirixServer> StartAsync(SquirixServerOptions options, CancellationToken cancellationToken = default)
    {
        if ((OperatingSystem.IsLinux() || OperatingSystem.IsMacOS()) && Environment.Version is { Major: 10, Build: < 15 })
        {
            throw new PlatformNotSupportedException(
                $"Squirix.Server requires .NET 10.0.15 or later on Linux and macOS to report disk flush failures. The current runtime is {Environment.Version}.");
        }

        Configurator.ApplyRuntimeDefaults(options);
        options.Validate();

        var services = new NodeServices();
        var environment = Environment.GetEnvironmentVariable("DOTNET_ENVIRONMENT") ?? "Production";
        var settingsFilePath = options.SettingsFilePath;
        var settingsDirectory = settingsFilePath == null ? Directory.GetCurrentDirectory() : Path.GetDirectoryName(settingsFilePath)!;
        var configuration = new ServerLoggingSettings(Path.Join(AppContext.BaseDirectory, "appsettings.defaults.json"), settingsDirectory, environment, settingsFilePath);
        try
        {
#pragma warning disable RS0030 // The standalone composition root supplies the console writer to its injected logging factory.
            _ = services.Own<IServerLoggerFactory>(_ => new ServerLoggerFactory(configuration, Console.Out.WriteLine));
#pragma warning restore RS0030
            await NodeConfiguration.ConfigureNodeAsync(services, options, null, cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            configuration.Dispose();
            throw;
        }

#pragma warning disable CA2000 // StartApplicationAsync takes ownership, including rollback on startup failure.
        var application = ServerApplication.Build(services, configuration);
#pragma warning restore CA2000
        var handle = await ApplicationHandle.StartApplicationAsync(
            application,
            static (app, token) => ServerHostingComposition.OpenStorageAsync(app.Services, token),
            cancellationToken).ConfigureAwait(false);
        return new SquirixServer(handle);
    }

    /// <summary>Declares an empty data group through the current catalog leader. This does not move keys or grant serving authority.</summary>
    /// <param name="clusterId">The intended cluster identity.</param>
    /// <param name="operationId">A stable, nonempty identity. Retry an uncertain result with the same identity and plan.</param>
    /// <param name="preferredLeader">An initial voter preferred for the first election.</param>
    /// <param name="voters">Distinct enrolled node identities matching the cluster replication factor.</param>
    /// <param name="cancellationToken">Cancels the wait for confirmation.</param>
    /// <returns>The committed group identity, or null for a conflicting, retired or inadmissible plan.</returns>
    public Task<Guid?> DeclareGroupAsync(Guid clusterId, Guid operationId, string preferredLeader, IReadOnlyList<string> voters, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(preferredLeader);
        ArgumentNullException.ThrowIfNull(voters);
        return ObservePlacementAsync(_handle.Placement(), worker => worker.DeclareGroupAsync(clusterId, operationId, preferredLeader, voters, cancellationToken));
    }

    /// <summary>Requests evacuation of one admitted volume. Repeat with the same identity to read committed progress.</summary>
    /// <param name="clusterId">Expected cluster.</param>
    /// <param name="operationId">Stable request ID.</param>
    /// <param name="nodeId">Member to remove.</param>
    /// <param name="incarnation">Expected volume identity.</param>
    /// <param name="cancellationToken">Cancels the wait without rolling back a committed request.</param>
    /// <returns>Current progress, a refusal, or the original retirement result.</returns>
    public Task<SquirixNodeRemovalStatus> RemoveNodeAsync(Guid clusterId, Guid operationId, string nodeId, Guid incarnation, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(nodeId);
        var request = new CatalogRemovalRequest(clusterId, operationId, nodeId, incarnation);
        return ObservePlacementAsync(_handle.Placement(), worker => worker.BeginRemovalAsync(request, cancellationToken));
    }

    /// <summary>Reads placement controls on the local catalog leader through a fresh quorum barrier.</summary>
    /// <param name="cancellationToken">Cancels the read.</param>
    /// <returns>A detached policy for the host administrator to inspect or edit.</returns>
    /// <exception cref="InvalidOperationException">The host is not an active range catalog leader.</exception>
    public Task<SquirixPlacementPolicy> ReadPlacementAsync(CancellationToken cancellationToken = default) =>
        ObservePlacementAsync(_handle.Placement(), worker => worker.ReadPolicyAsync(cancellationToken));

    /// <summary>Reads an admitted node and its placement budget through a fresh catalog quorum barrier.</summary>
    /// <param name="nodeId">The authenticated identifier of a node admitted after bootstrap.</param>
    /// <param name="cancellationToken">Cancels the read.</param>
    /// <returns>The recorded budget or a blank enrollment bound to this admission and catalog revision.</returns>
    /// <exception cref="InvalidOperationException">The host is not the catalog leader or the node has no join admission.</exception>
    public Task<SquirixPlacementHost> ReadPlacementHostAsync(string nodeId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(nodeId);
        return ObservePlacementAsync(_handle.Placement(), worker => worker.ReadHostAsync(nodeId, cancellationToken));
    }

    /// <summary>Applies an in-process administrative edit if the observed catalog revision is still current.</summary>
    /// <param name="policy">An edited snapshot from <see cref="ReadPlacementAsync" />.</param>
    /// <param name="cancellationToken">Cancels the wait. Read back the policy after an ambiguous outcome.</param>
    /// <returns>True when the requested policy is confirmed. Invalid or conflicting edits return false.</returns>
    public Task<bool> TryApplyPlacementAsync(SquirixPlacementPolicy policy, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(policy);
        return ObservePlacementAsync(_handle.Placement(), worker => worker.ApplyPolicyAsync(policy, cancellationToken));
    }

    /// <summary>Assigns an enrolled host as a nonvoting learner. Promotion requires catch-up and joint consensus.</summary>
    /// <param name="candidate">A fresh host snapshot from the catalog leader.</param>
    /// <param name="operationId">Stable identity of this request across retries.</param>
    /// <param name="groupId">The data group to reconfigure.</param>
    /// <param name="replacedNodeId">The current voter to replace after catch-up.</param>
    /// <param name="cancellationToken">Cancels the wait without rolling back committed work.</param>
    /// <returns>True for a confirmed assignment, including an identical retry. This does not confirm promotion.</returns>
    public Task<bool> TryAssignReplicaAsync(SquirixPlacementHost candidate, Guid operationId, Guid groupId, string replacedNodeId, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(candidate);
        ArgumentException.ThrowIfNullOrWhiteSpace(replacedNodeId);
        var plan = new CatalogLearnerPlan(operationId, groupId, candidate.NodeId, replacedNodeId);
        return ObservePlacementAsync(_handle.Placement(), worker => worker.AssignReplicaAsync(candidate, plan, cancellationToken));
    }

    /// <summary>Approves a joined host for placement without assigning any replicas or changing the voter set.</summary>
    /// <param name="host">An enrollment from <see cref="ReadPlacementHostAsync" /> with operator-supplied capacity and foreground measurements.</param>
    /// <param name="cancellationToken">Cancels the wait. Read the host again after an ambiguous outcome.</param>
    /// <returns>True when the exact budget is confirmed. Invalid, stale or repeated enrollments return false.</returns>
    public Task<bool> TryEnrollPlacementHostAsync(SquirixPlacementHost host, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(host);
        return ObservePlacementAsync(_handle.Placement(), worker => worker.EnrollHostAsync(host, cancellationToken));
    }

    /// <summary>Requests one equal-share expansion from the original map to a ready, empty data group.</summary>
    /// <param name="snapshot">A quorum-confirmed snapshot. Local policy edits must be applied and read back separately.</param>
    /// <param name="target">The group identity returned by <see cref="DeclareGroupAsync" />.</param>
    /// <param name="cancellationToken">Cancels the wait for acceptance. Retry with the same target after an uncertain result.</param>
    /// <returns>True when the expansion was accepted, including a retry. Check the placement snapshot for completion.</returns>
    public Task<bool> TryExpandAsync(SquirixPlacementPolicy snapshot, Guid target, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(snapshot);
        return ObservePlacementAsync(_handle.Placement(), worker => worker.ExpandAsync(snapshot, target, cancellationToken));
    }

    /// <summary>
    /// Stops the server and logs stop failures. If workers exceed the 30-second shutdown budget, this call returns
    /// and storage stays open until the workers exit. Journal draining has its own timeout.
    /// </summary>
    /// <returns>A task that completes when shutdown completes or worker cleanup is deferred.</returns>
    public ValueTask DisposeAsync() => _handle.DisposeAsync();

    /// <summary>Starts the Squirix server host runtime using discovered settings or ephemeral defaults.</summary>
    /// <param name="configure">Optional callback applied to server options before startup.</param>
    /// <param name="cancellationToken">Cancellation token for server startup.</param>
    /// <returns>A server host lifetime handle.</returns>
    internal static async ValueTask<SquirixServer> StartAsync(Action<SquirixServerOptions>? configure, CancellationToken cancellationToken = default)
    {
        var options = await Configurator.LoadOrCreateDefaultAsync(cancellationToken).ConfigureAwait(false);
        configure?.Invoke(options);
        return await StartAsync(options, cancellationToken).ConfigureAwait(false);
    }

    private static async Task<T> ObservePlacementAsync<T>(RangePlacementWorker placement, Func<RangePlacementWorker, Task<T>> operation)
    {
        try
        {
            return await operation(placement).ConfigureAwait(false);
        }
        catch (ServerCallException error) when (error.StatusCode is FrameStatus.Unavailable or FrameStatus.DeadlineExceeded or FrameStatus.Aborted)
        {
            throw new InvalidOperationException("Placement outcome is uncertain. Read the current catalog before retrying.", error);
        }
    }

    [ThreadSafe]
    internal sealed class ApplicationHandle : IAsyncDisposable
    {
        private readonly ServerApplication _app;
        private readonly TaskCompletionSource _disposed = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private int _disposeStarted;

        internal ApplicationHandle(ServerApplication app)
        {
            ArgumentNullException.ThrowIfNull(app);
            _app = app;
        }

        internal CancellationToken ApplicationStopping => _app.Services.Require<INodeLifetime>().ApplicationStopping;

        internal Uri ManagementUri => _app.Services.Require<NativeClientService>().ManagementUri!;

        internal Uri? RespUri => _app.Services.Require<NativeClientService>().RespUri;

        /// <summary>Stops the server application, then releases the owned host; repeated and concurrent calls share one disposal.</summary>
        /// <returns>A task that completes when shutdown completes or worker cleanup is deferred.</returns>
        public ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _disposeStarted, 1) == 0)
                _ = RunDisposeAsync();

            return new ValueTask(_disposed.Task);
        }

        /// <summary>
        /// Configures and starts a built application. When configuration or startup fails, whatever already started is stopped and the application is
        /// released, then the original exception is rethrown; a cleanup failure is logged and never replaces it.
        /// </summary>
        /// <param name="app">The built application; ownership transfers to the returned handle or is released on failure.</param>
        /// <param name="configure">Callback applied to the built application before it starts.</param>
        /// <param name="cancellationToken">Cancellation token for startup only; cleanup does not observe it.</param>
        /// <returns>A handle owning the started application.</returns>
        internal static async ValueTask<ApplicationHandle> StartApplicationAsync(
            ServerApplication app,
            Func<ServerApplication, CancellationToken, Task> configure,
            CancellationToken cancellationToken)
        {
            await StartWithRollbackAsync(app, configure, cancellationToken).ConfigureAwait(false);
            return new ApplicationHandle(app);
        }

        internal static async Task StartWithRollbackAsync(ServerApplication app, Func<ServerApplication, CancellationToken, Task> configure, CancellationToken cancellationToken)
        {
            ArgumentNullException.ThrowIfNull(app);
            ArgumentNullException.ThrowIfNull(configure);
            var logger = app.Services.Require<IServerLoggerFactory>().CreateLogger<SquirixServer>();
            try
            {
                await configure(app, cancellationToken).ConfigureAwait(false);
                await app.StartAsync(cancellationToken).ConfigureAwait(false);
            }
            catch
            {
                try
                {
                    await new ApplicationHandle(app).DisposeAsync().ConfigureAwait(false);
                }
                catch (Exception cleanupException)
                {
                    LogCleanupFailure(logger, cleanupException);
                }

                throw;
            }
        }

        internal RangePlacementWorker Placement() => ThrowHelper.Required(FindPlacement(), "Placement controls require a range cluster.");

        internal RangePlacementWorker? FindPlacement()
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposeStarted) != 0, this);
            foreach (var service in _app.Services.All<INodeService>())
            {
                if (service is RangePlacementWorker placement)
                    return placement;
            }

            return null;
        }

        private static void LogCleanupFailure(IServerLogger logger, Exception cleanupException) => _ = Isolated.Run(
            (Logger: logger, Cleanup: cleanupException),
            static state => DiagnosticsLog.HostDisposeFailedAfterStartFailure(state.Logger, state.Cleanup));

        private async Task RunDisposeAsync()
        {
            try
            {
                var logger = _app.Services.Require<IServerLoggerFactory>().CreateLogger<SquirixServer>();
                try
                {
                    // Journal draining has its own durability budget after the other services have stopped.
                    // The deadline already reports a timeout. Logging it again can block disposal on the same sink.
                    _ = await _app.StopWithinBudgetAsync(CancellationToken.None).ConfigureAwait(false);
                }
                catch (Exception ex)
                {
                    DiagnosticsLog.HostStopFailedOnDispose(logger, ex);
                }
                finally
                {
                    await _app.DisposeAsync().ConfigureAwait(false);
                }

                _disposed.SetResult();
            }
            catch (Exception ex)
            {
                _disposed.SetException(ex);
            }
        }
    }
}
