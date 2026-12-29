using System.Collections.Generic;
using Squirix.Server.Clustering;
using Squirix.Server.ClusterRuntime.Dynamic;

namespace Squirix.Server.Node.Services;

internal sealed class ClusterReadView
{
    internal ClusterReadView(ReadStatus status, CatalogCheckpoint? checkpoint = null)
    {
        Status = status;
        Checkpoint = checkpoint;
    }

    internal ReadStatus Status { get; }

    internal CatalogCheckpoint? Checkpoint { get; }

    internal string? EventCursor { get; init; }

    internal ClusterObservations? Observations { get; set; }

    internal Topology? Topology { get; init; }

    internal bool IsTopologyConfirmed { get; init; }

    internal ContinuationToken? Continuation { get; init; }

    internal IReadOnlyList<Member>? Members { get; init; }

    internal IReadOnlyList<ReplicaGroup>? Groups { get; init; }

    internal IReadOnlyList<KeyRange>? Ranges { get; init; }

    internal Operation? Operation { get; init; }

    internal IReadOnlyList<Operation>? Operations { get; init; }
}
