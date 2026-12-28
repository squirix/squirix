using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Node.Services;

namespace Squirix.Server.Clustering;

/// <summary>Manages the dynamic cluster attached to one running server.</summary>
/// <remarks>
/// Embedded calls run with the host's authority. HTTPS authorization callbacks apply only to the management listener.
/// Use <see cref="Capabilities"/> to check server support. Submit changes to the current catalog leader.
/// </remarks>
public sealed partial class Cluster
{
    private readonly SquirixServer.ApplicationHandle _handle;

    internal Cluster(SquirixServer.ApplicationHandle handle)
    {
        _handle = handle;
    }

    /// <summary>Gets the embedded features supported by this server mode.</summary>
    public Capabilities Capabilities => _handle.FindPlacement() is { } worker
        ? new(true, transfers: worker.SupportsLeadershipTransfer, evaluations: worker.SupportsRebalance)
        : new(false);

    /// <summary>Evacuates one volume. Only a matching retirement proves permanent exclusion.</summary>
    /// <param name="request">The original cluster, operation, node and volume identity, including on retries.</param>
    /// <param name="cancellationToken">Cancels the wait. Reconcile with a confirmed operation read after possible dispatch.</param>
    /// <returns>Removal progress or the reason the request could not proceed.</returns>
    public Task<CommandResult> RemoveNodeAsync(RemoveNodeRequest request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        cancellationToken.ThrowIfCancellationRequested();
        var removal = new CatalogRemovalRequest(request.ClusterId, request.OperationId, request.NodeId, request.Incarnation);
        return _handle.FindPlacement() is { } worker
            ? worker.SubmitRemovalAsync(removal, cancellationToken)
            : Task.FromResult(new CommandResult(CommandCode.DynamicClusterDisabled));
    }

    /// <summary>Looks up a durable operation without starting or retrying it.</summary>
    /// <param name="query">The operation reference and optional consistency requirements.</param>
    /// <param name="cancellationToken">Cancels this lookup.</param>
    /// <returns>The recorded operation or the reason no record was returned.</returns>
    public Task<OperationResult> GetOperationAsync(OperationQuery query, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(query);
        var page = new PageQuery
        {
            ExpectedClusterId = query.ExpectedClusterId,
            ExpectedCatalogRevision = query.ExpectedCatalogRevision,
            RequireCatalogQuorum = query.RequireCatalogQuorum,
            OperationKey = OperationKey.Decode(query.OperationRef),
        };
        return ReadPageAsync(ClusterCollection.Operation, page, static (view, confirmed) => new OperationResult(view, confirmed), cancellationToken);
    }

    /// <summary>Reads a revision-pinned page of active and retained catalog operations.</summary>
    /// <param name="query">Filters and continuation. Repeat all filters on every page.</param>
    /// <param name="cancellationToken">Cancels this read.</param>
    /// <returns>The selected operations or the reason the read was refused.</returns>
    public Task<OperationsResult> GetOperationsAsync(PageQuery query, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(query);
        return ReadPageAsync(ClusterCollection.Operations, query, static (view, confirmed) => new OperationsResult(view, confirmed), cancellationToken);
    }

    /// <summary>Reads active members in admission order at one catalog revision.</summary>
    /// <param name="query">Page size, identity and consistency requirements and optional continuation.</param>
    /// <param name="cancellationToken">Cancels this read.</param>
    /// <returns>The requested page or the reason the read was refused.</returns>
    public Task<MembersResult> GetNodesAsync(PageQuery query, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(query);
        return ReadPageAsync(ClusterCollection.Nodes, query, static (view, confirmed) => new MembersResult(view, confirmed), cancellationToken);
    }

    /// <summary>Reads the metadata group followed by active data groups in catalog order at one catalog revision.</summary>
    /// <param name="query">Page size, identity and consistency requirements and optional continuation.</param>
    /// <param name="cancellationToken">Cancels this read.</param>
    /// <returns>The requested page or the reason the read was refused.</returns>
    public Task<ReplicaGroupsResult> GetGroupsAsync(PageQuery query, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(query);
        return ReadPageAsync(ClusterCollection.Groups, query, static (view, confirmed) => new ReplicaGroupsResult(view, confirmed), cancellationToken);
    }

    /// <summary>Reads published base intervals in key order at one catalog revision.</summary>
    /// <param name="query">Page size, identity and consistency requirements and optional continuation.</param>
    /// <param name="cancellationToken">Cancels this read.</param>
    /// <returns>The requested page or the reason the read was refused.</returns>
    public Task<RangesResult> GetRangesAsync(PageQuery query, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(query);
        return ReadPageAsync(ClusterCollection.Ranges, query, static (view, confirmed) => new RangesResult(view, confirmed), cancellationToken);
    }

    /// <summary>Reads topology, placement and progress from one checkpoint, with independently sampled local replica evidence.</summary>
    /// <param name="query">Optional identity and consistency requirements. Local reads contact no peers.</param>
    /// <param name="cancellationToken">Cancels this read.</param>
    /// <returns>A snapshot on success or the reason the read was refused.</returns>
    public async Task<SnapshotResult> GetSnapshotAsync(SnapshotQuery? query = null, CancellationToken cancellationToken = default)
    {
        var view = await ReadViewAsync(
            ClusterCollection.Snapshot,
            query?.ExpectedClusterId,
            query?.RequireCatalogQuorum == true,
            null,
            cancellationToken).ConfigureAwait(false);
        return view.Topology == null
            ? new SnapshotResult(view.Status, view.Checkpoint?.Revision)
            : new SnapshotResult(new Snapshot(view.Topology, view.Checkpoint, view.EventCursor!, cancellationToken));
    }

    /// <summary>Reads one catalog revision and local replica observations. Confirmation applies only to catalog facts.</summary>
    /// <param name="query">Optional identity and consistency requirements. The default reads local state without contacting peers.</param>
    /// <param name="cancellationToken">Cancels this read.</param>
    /// <returns>A result whose <see cref="TopologyResult.Topology"/> is populated only on success. A quorum read never falls back to local state.</returns>
    public async Task<TopologyResult> GetTopologyAsync(TopologyQuery? query = null, CancellationToken cancellationToken = default)
    {
        var view = await ReadViewAsync(
            ClusterCollection.Topology,
            query?.ExpectedClusterId,
            query?.RequireCatalogQuorum == true,
            null,
            cancellationToken).ConfigureAwait(false);
        return view.Topology == null
            ? new TopologyResult(view.Status, view.Checkpoint?.Revision)
            : new TopologyResult(view.Topology);
    }

    private async Task<T> ReadPageAsync<T>(
        ClusterCollection collection,
        PageQuery query,
        Func<ClusterReadView, bool, T> project,
        CancellationToken token)
    {
        var view = await ReadViewAsync(collection, query.ExpectedClusterId, query.RequireCatalogQuorum, query, token).ConfigureAwait(false);
        return project(view, query.RequireCatalogQuorum);
    }

    private async Task<ClusterReadView> ReadViewAsync(
        ClusterCollection collection,
        Guid? expectedClusterId,
        bool confirmed,
        PageQuery? page,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (_handle.FindPlacement() is not { } placement)
            return new ClusterReadView(ReadStatus.DynamicClusterDisabled);

        try
        {
            return await placement.ReadViewAsync(collection, expectedClusterId, confirmed, page, cancellationToken).ConfigureAwait(false);
        }
        catch (ServerCallException error) when (error.StatusCode is FrameStatus.Unavailable or FrameStatus.DeadlineExceeded or FrameStatus.Aborted)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return new ClusterReadView(ReadStatus.QuorumUnavailable);
        }
    }
}
