using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Node.Services;

namespace Squirix.Server.Clustering;

/// <summary>Reads placement settings without projecting the full cluster snapshot.</summary>
public static class PlacementExtensions
{
    /// <summary>Reads placement controls on the local catalog leader through a fresh quorum barrier.</summary>
    /// <param name="cluster">The cluster to read.</param>
    /// <param name="cancellationToken">Cancels the read.</param>
    /// <returns>A detached policy for the host administrator to inspect or edit.</returns>
    /// <exception cref="InvalidOperationException">The host is not an active range catalog leader.</exception>
    public static Task<PlacementPolicy> GetPlacementAsync(this Cluster cluster, CancellationToken cancellationToken = default) =>
        ObservePlacementAsync(cluster, worker => worker.ReadPolicyAsync(cancellationToken));

    /// <summary>Reads an admitted node and its placement budget through a fresh catalog quorum barrier.</summary>
    /// <param name="cluster">The cluster to read.</param>
    /// <param name="nodeId">The authenticated identifier of a node admitted after bootstrap.</param>
    /// <param name="cancellationToken">Cancels the read.</param>
    /// <returns>The recorded budget or a blank enrollment bound to this admission and catalog revision.</returns>
    /// <exception cref="InvalidOperationException">The host is not the catalog leader or the node has no join admission.</exception>
    public static Task<PlacementHost> GetPlacementHostAsync(this Cluster cluster, string nodeId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(nodeId);
        return ObservePlacementAsync(cluster, worker => worker.ReadHostAsync(nodeId, cancellationToken));
    }

    private static async Task<T> ObservePlacementAsync<T>(Cluster cluster, Func<RangePlacementWorker, Task<T>> operation)
    {
        ArgumentNullException.ThrowIfNull(cluster);
        try
        {
            return await operation(cluster.Placement).ConfigureAwait(false);
        }
        catch (ServerCallException error) when (error.StatusCode is FrameStatus.Unavailable or FrameStatus.DeadlineExceeded or FrameStatus.Aborted)
        {
            throw new InvalidOperationException("The catalog could not confirm the placement read.", error);
        }
    }
}
