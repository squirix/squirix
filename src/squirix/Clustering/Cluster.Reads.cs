using System;
using System.Threading;
using System.Threading.Tasks;

namespace Squirix.Clustering;

public sealed partial class Cluster
{
    /// <summary>Reads the member through a fresh catalog quorum barrier.</summary>
    /// <param name="nodeId">The admitted node identifier.</param>
    /// <param name="cancellationToken">Cancels the read.</param>
    /// <returns>The member or the reason it is unavailable.</returns>
    public Task<NodeResult> GetNodeAsync(string nodeId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(nodeId);
        return CallAsync<string, NodeResult>(ClusterMethod.GetNode, nodeId, cancellationToken);
    }

    /// <summary>Reads the policy through a fresh catalog quorum barrier.</summary>
    /// <param name="cancellationToken">Cancels the read.</param>
    /// <returns>The policy or the reason it is unavailable.</returns>
    public Task<PlacementResult> GetPlacementAsync(CancellationToken cancellationToken = default) =>
        CallAsync<Guid?, PlacementResult>(ClusterMethod.GetPlacement, null, cancellationToken);

    /// <summary>Reads the host through a fresh catalog quorum barrier.</summary>
    /// <param name="nodeId">The admitted node identifier.</param>
    /// <param name="cancellationToken">Cancels the read.</param>
    /// <returns>The host or the reason it is unavailable.</returns>
    public Task<PlacementHostResult> GetPlacementHostAsync(string nodeId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(nodeId);
        return CallAsync<string, PlacementHostResult>(ClusterMethod.GetPlacementHost, nodeId, cancellationToken);
    }

    private Task<GroupResult> ReadGroupAsync(Guid? groupId, CancellationToken cancellationToken) =>
        CallAsync<Guid?, GroupResult>(ClusterMethod.GetGroup, groupId, cancellationToken);
}
