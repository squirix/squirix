using System.Threading;
using Squirix.Server.ClusterRuntime.Dynamic;

namespace Squirix.Server.Clustering;

/// <summary>The immutable placement policy and admission limits at the snapshot revision.</summary>
public sealed class PlacementSnapshot
{
    internal PlacementSnapshot(RangeCatalogMetadata metadata, CatalogMembership members, CancellationToken token)
    {
        PolicyRevision = metadata.Policy.Revision;
        IsPaused = metadata.Policy.Paused;
        IsObserveOnly = metadata.Policy.ObserveOnly;
        MaxConcurrentTransfers = metadata.Policy.Concurrency;
        LowThresholdBasisPoints = metadata.Policy.Low;
        HighThresholdBasisPoints = metadata.Policy.High;
        AllowsLeaderTransfers = metadata.Policy.Execution.Leader;
        AllowsReplicaMoves = metadata.Policy.Execution.Replica;
        AllowsRangeTransfers = metadata.Policy.Execution.Transfer;
        AllowsRangeSplits = metadata.Policy.Execution.Split;
        AllowsRangeMerges = metadata.Policy.Execution.Merge;
        Budget = metadata.Budget is { } budget ? new PlacementBudget(budget, members, token) : null;
        PendingPlan = metadata.Placement.Pending is { } plan ? new PlacementPlan(plan, metadata.Placement.AcceptedAt) : null;
    }

    /// <summary>Gets the revision of the last policy change.</summary>
    public ulong PolicyRevision { get; }

    /// <summary>Gets a value indicating whether new plans are paused.</summary>
    public bool IsPaused { get; }

    /// <summary>Gets a value indicating whether the planner only recommends changes.</summary>
    public bool IsObserveOnly { get; }

    /// <summary>Gets the configured transfer ceiling before individual host limits.</summary>
    public int MaxConcurrentTransfers { get; }

    /// <summary>Gets the cold threshold in basis points.</summary>
    public int LowThresholdBasisPoints { get; }

    /// <summary>Gets the hot threshold in basis points.</summary>
    public int HighThresholdBasisPoints { get; }

    /// <summary>Gets a value indicating whether the policy enables leader transfers.</summary>
    public bool AllowsLeaderTransfers { get; }

    /// <summary>Gets a value indicating whether the policy enables replica moves.</summary>
    public bool AllowsReplicaMoves { get; }

    /// <summary>Gets a value indicating whether the policy enables range transfers.</summary>
    public bool AllowsRangeTransfers { get; }

    /// <summary>Gets a value indicating whether the policy enables splitting ranges.</summary>
    public bool AllowsRangeSplits { get; }

    /// <summary>Gets a value indicating whether the policy enables merging ranges.</summary>
    public bool AllowsRangeMerges { get; }

    /// <summary>Gets the admission limits, or null when no budget is configured.</summary>
    public PlacementBudget? Budget { get; }

    /// <summary>Gets the accepted planner intent, if any.</summary>
    public PlacementPlan? PendingPlan { get; }
}
