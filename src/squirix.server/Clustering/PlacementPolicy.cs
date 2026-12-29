using Squirix.Server.ClusterRuntime.Dynamic;

namespace Squirix.Server.Clustering;

public sealed partial class PlacementPolicy
{
    internal PlacementPolicy(CatalogCheckpoint state, string observation)
    {
        ClusterId = state.ClusterId;
        CatalogRevision = state.Revision;
        var metadata = state.Ranges!.Metadata;
        var policy = metadata.Policy;
        PolicyRevision = policy.Revision;
        ExpansionOperation = metadata.Expansion?.Plan;
        ExpansionTarget = metadata.Expansion?.Target;
        ExpansionBlocked = metadata.Expansion?.ExportFailures(metadata) >= 2;
        ExpansionCompleted = metadata.Expansion is { Completed: > 0 };
        PendingOperation = metadata.Expansion is { Completed: 0 } active ? active.Plan : metadata.Placement.Pending?.Id;
        Observation = observation;
        IsObserveOnly = policy.ObserveOnly;
        IsPaused = policy.Paused;
        MaxConcurrentTransfers = policy.Concurrency;
        LowThresholdBasisPoints = policy.Low;
        HighThresholdBasisPoints = policy.High;
        AllowsLeaderTransfers = policy.Execution.Leader;
        AllowsReplicaMoves = policy.Execution.Replica;
        AllowsRangeTransfers = policy.Execution.Transfer;
        AllowsRangeSplits = policy.Execution.Split;
        AllowsRangeMerges = policy.Execution.Merge;
    }
}
