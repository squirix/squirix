using System.Collections.Generic;
using Squirix.Server.Cluster.Dynamic;

namespace Squirix.Server.Node.Services;

internal sealed class ClusterReadView
{
    internal ClusterReadView(ClusterReadStatus status, CatalogCheckpoint? checkpoint = null)
    {
        Status = status;
        Checkpoint = checkpoint;
    }

    internal ClusterReadStatus Status { get; }

    internal CatalogCheckpoint? Checkpoint { get; }

    internal string? EventCursor { get; init; }

    internal ClusterTopology? Topology { get; init; }

    internal ClusterContinuation? Continuation { get; init; }

    internal IReadOnlyList<ClusterMember>? Members { get; init; }

    internal IReadOnlyList<ReplicaGroup>? Groups { get; init; }

    internal IReadOnlyList<ClusterRange>? Ranges { get; init; }

    internal ClusterOperation? Operation { get; init; }

    internal IReadOnlyList<ClusterOperation>? Operations { get; init; }
}
