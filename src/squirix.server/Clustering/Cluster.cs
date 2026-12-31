using System;
using System.Diagnostics.CodeAnalysis;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Node.Services;
using Squirix.Server.Utils;

namespace Squirix.Server.Clustering;

/// <summary>Manages the dynamic cluster attached to one running server.</summary>
/// <remarks>
/// Embedded calls run with the host's authority.
/// Use <see cref="GetCapabilitiesAsync"/> to check server support. Submit changes to the current catalog leader.
/// </remarks>
[SuppressMessage("Maintainability", "SQR0002", Justification = "The two public cluster facades expose one method per operation. Their implementation is split by responsibility.")]
public sealed partial class Cluster
{
    private readonly Func<RangePlacementWorker?> _findPlacement;
    private readonly CancellationToken _stopping;

    internal Cluster(SquirixServer.ApplicationHandle handle)
    {
        _findPlacement = handle.FindPlacement;
        _stopping = handle.ApplicationStopping;
    }

    internal Cluster(RangePlacementWorker? worker, CancellationToken stopping)
    {
        _findPlacement = () => worker;
        _stopping = stopping;
    }

    /// <summary>Gets the embedded features supported by this server mode.</summary>
    internal Capabilities Capabilities => FindPlacement() is { } worker
        ? new Capabilities(true, worker.SupportsLeadershipTransfer, worker.SupportsRebalance)
        : new Capabilities(false);

    internal RangePlacementWorker Placement => ThrowHelper.Required(FindPlacement(), "Placement controls require a range cluster.");

    /// <summary>Reads the capabilities supported by this server.</summary>
    /// <param name="cancellationToken">Cancels the read.</param>
    /// <returns>The supported features and limits.</returns>
    public Task<Capabilities> GetCapabilitiesAsync(CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return Task.FromResult(Capabilities);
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
            Confirmed = query.Confirmed,
            OperationKey = OperationKey.Decode(query.OperationRef),
        };
        return this.ReadPageAsync(ClusterCollection.Operation, page, static (view, confirmed) => new OperationResult(view, confirmed), cancellationToken);
    }

    /// <summary>Reads a revision-pinned page of active and retained catalog operations.</summary>
    /// <param name="query">Filters and continuation. Repeat all filters on every page.</param>
    /// <param name="cancellationToken">Cancels this read.</param>
    /// <returns>The selected operations or the reason the read was refused.</returns>
    public Task<PageResult<Operation>> GetOperationsAsync(PageQuery? query = null, CancellationToken cancellationToken = default)
    {
        query ??= new PageQuery();
        return this.ReadPageAsync(ClusterCollection.Operations, query, static (view, confirmed) => new PageResult<Operation>(view, confirmed, view.Operations), cancellationToken);
    }

    /// <summary>Reads active members in admission order at one catalog revision.</summary>
    /// <param name="query">Page size, identity and consistency requirements and optional continuation.</param>
    /// <param name="cancellationToken">Cancels this read.</param>
    /// <returns>The requested page or the reason the read was refused.</returns>
    public Task<PageResult<Member>> GetNodesAsync(PageQuery? query = null, CancellationToken cancellationToken = default)
    {
        query ??= new PageQuery();
        return this.ReadPageAsync(ClusterCollection.Nodes, query, static (view, confirmed) => new PageResult<Member>(view, confirmed, view.Members), cancellationToken);
    }

    /// <summary>Reads the metadata group followed by active data groups in catalog order at one catalog revision.</summary>
    /// <param name="query">Page size, identity and consistency requirements and optional continuation.</param>
    /// <param name="cancellationToken">Cancels this read.</param>
    /// <returns>The requested page or the reason the read was refused.</returns>
    public Task<PageResult<ReplicaGroup>> GetGroupsAsync(PageQuery? query = null, CancellationToken cancellationToken = default)
    {
        query ??= new PageQuery();
        return this.ReadPageAsync(ClusterCollection.Groups, query, static (view, confirmed) => new PageResult<ReplicaGroup>(view, confirmed, view.Groups), cancellationToken);
    }

    /// <summary>Reads published base intervals in key order at one catalog revision.</summary>
    /// <param name="query">Page size, identity and consistency requirements and optional continuation.</param>
    /// <param name="cancellationToken">Cancels this read.</param>
    /// <returns>The requested page or the reason the read was refused.</returns>
    public Task<RangesResult> GetRangesAsync(PageQuery? query = null, CancellationToken cancellationToken = default)
    {
        query ??= new PageQuery();
        return this.ReadPageAsync(ClusterCollection.Ranges, query, static (view, confirmed) => new RangesResult(view, confirmed), cancellationToken);
    }

    /// <summary>Reads the published catalog through a fresh quorum barrier on the catalog leader.</summary>
    /// <remarks>On success, the revision and placement are available together. Replica observations remain local.</remarks>
    /// <param name="expectedClusterId">Optional persistent cluster identifier to check before reading.</param>
    /// <param name="cancellationToken">Cancels this read.</param>
    /// <returns>A confirmed snapshot or the reason the read was refused. Never falls back to local state.</returns>
    public async Task<ConfirmedSnapshotResult> GetConfirmedSnapshotAsync(Guid? expectedClusterId = null, CancellationToken cancellationToken = default)
    {
        var view = await this.ReadViewAsync(ClusterCollection.Snapshot, expectedClusterId, true, null, cancellationToken).ConfigureAwait(false);
        return new ConfirmedSnapshotResult(view, cancellationToken);
    }

    /// <summary>Reads topology, placement and progress from a local checkpoint without contacting peers.</summary>
    /// <param name="expectedClusterId">Optional persistent cluster identifier to check before reading.</param>
    /// <param name="cancellationToken">Cancels this read.</param>
    /// <returns>A snapshot on success or the reason the read was refused.</returns>
    public async Task<SnapshotResult> GetSnapshotAsync(Guid? expectedClusterId = null, CancellationToken cancellationToken = default)
    {
        var view = await this.ReadViewAsync(ClusterCollection.Snapshot, expectedClusterId, false, null, cancellationToken).ConfigureAwait(false);
        return view.Topology == null
            ? new SnapshotResult(view.Status, view.Checkpoint?.Revision) { PageCursor = view.EventCursor }
            : new SnapshotResult(new Snapshot(view.Topology, view.Checkpoint, view.EventCursor!, cancellationToken));
    }

    /// <summary>Reads the topology through a fresh catalog quorum barrier. Replica observations remain local.</summary>
    /// <param name="expectedClusterId">Optional persistent cluster identifier to check before reading.</param>
    /// <param name="cancellationToken">Cancels this read.</param>
    /// <returns>A confirmed topology or the reason the read was refused. Never falls back to local state.</returns>
    public async Task<ConfirmedTopologyResult> GetConfirmedTopologyAsync(Guid? expectedClusterId = null, CancellationToken cancellationToken = default)
    {
        var view = await this.ReadViewAsync(ClusterCollection.Topology, expectedClusterId, true, null, cancellationToken).ConfigureAwait(false);
        return new ConfirmedTopologyResult(view);
    }

    /// <summary>Reads the local topology and replica observations without contacting peers.</summary>
    /// <param name="expectedClusterId">Optional persistent cluster identifier to check before reading.</param>
    /// <param name="cancellationToken">Cancels this read.</param>
    /// <returns>A local topology or the reason the read was refused.</returns>
    public async Task<TopologyResult> GetTopologyAsync(Guid? expectedClusterId = null, CancellationToken cancellationToken = default)
    {
        var view = await this.ReadViewAsync(ClusterCollection.Topology, expectedClusterId, false, null, cancellationToken).ConfigureAwait(false);
        return view.Topology == null
            ? new TopologyResult(view.Status, view.Checkpoint?.Revision)
            : new TopologyResult(view.Topology);
    }

    internal Task<OperationResult> ReadProgressAsync(string reference, CancellationToken token) => GetOperationAsync(reference, token);

    internal RangePlacementWorker? FindPlacement() => _findPlacement();

    internal Task<CommandResult> SubmitRemoveNodeAsync(RemoveNodeRequest request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        cancellationToken.ThrowIfCancellationRequested();
        var removal = new CatalogRemovalRequest(request.ClusterId, request.OperationId, request.NodeId, request.Incarnation);
        return FindPlacement() is { } worker
            ? worker.SubmitRemovalAsync(removal, cancellationToken)
            : Task.FromResult(new CommandResult(CommandCode.DynamicClusterDisabled));
    }
}
