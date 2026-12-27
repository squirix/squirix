using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster.Dynamic;

namespace Squirix.Server;

/// <summary>Reads the dynamic cluster attached to one running server.</summary>
public sealed class ClusterManagement
{
    private readonly SquirixServer.ApplicationHandle _handle;

    internal ClusterManagement(SquirixServer.ApplicationHandle handle)
    {
        _handle = handle;
    }

    /// <summary>Reads topology, placement and progress from one checkpoint, with independently sampled local replica evidence.</summary>
    /// <param name="query">Optional identity and consistency requirements. Local reads contact no peers.</param>
    /// <param name="cancellationToken">Cancels this read.</param>
    /// <returns>A snapshot on success or the reason the read was refused.</returns>
    public async Task<ClusterSnapshotResult> GetSnapshotAsync(ClusterSnapshotQuery? query = null, CancellationToken cancellationToken = default)
    {
        var (status, topology, checkpoint) = await ReadViewAsync(query?.ExpectedClusterId, query?.RequireCatalogQuorum == true, cancellationToken).ConfigureAwait(false);
        return topology == null
            ? new ClusterSnapshotResult(status)
            : new ClusterSnapshotResult(new ClusterSnapshot(topology, checkpoint, cancellationToken));
    }

    /// <summary>Reads one catalog revision and local replica observations. Confirmation applies only to catalog facts.</summary>
    /// <param name="query">Optional identity and consistency requirements. The default reads local state without contacting peers.</param>
    /// <param name="cancellationToken">Cancels this read.</param>
    /// <returns>A result whose <see cref="ClusterTopologyResult.Topology"/> is populated only on success. A quorum read never falls back to local state.</returns>
    public async Task<ClusterTopologyResult> GetTopologyAsync(ClusterTopologyQuery? query = null, CancellationToken cancellationToken = default)
    {
        var (status, topology, _) = await ReadViewAsync(query?.ExpectedClusterId, query?.RequireCatalogQuorum == true, cancellationToken).ConfigureAwait(false);
        return topology == null ? new ClusterTopologyResult(status) : new ClusterTopologyResult(topology);
    }

    private async Task<(ClusterReadStatus Status, ClusterTopology? Topology, CatalogCheckpoint? Checkpoint)> ReadViewAsync(
        Guid? expectedClusterId,
        bool confirmed,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (_handle.FindPlacement() is not { } placement)
            return (ClusterReadStatus.DynamicClusterDisabled, null, null);

        try
        {
            return await placement.ReadViewAsync(expectedClusterId, confirmed, cancellationToken).ConfigureAwait(false);
        }
        catch (ServerCallException error) when (error.StatusCode is FrameStatus.Unavailable or FrameStatus.DeadlineExceeded or FrameStatus.Aborted)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return (ClusterReadStatus.QuorumUnavailable, null, null);
        }
    }
}
