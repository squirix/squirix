using System;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Node.Services;

namespace Squirix.Server.Clustering;

/// <summary>A detached policy edit based on a quorum-confirmed catalog revision. Do not edit concurrently.</summary>
public sealed class PlacementPolicy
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
        ObserveOnly = policy.ObserveOnly;
        Paused = policy.Paused;
        Concurrency = policy.Concurrency;
        Low = policy.Low;
        High = policy.High;
        Leader = policy.Execution.Leader;
        Replica = policy.Execution.Replica;
        Transfer = policy.Execution.Transfer;
        Split = policy.Execution.Split;
        Merge = policy.Execution.Merge;
    }

    /// <summary>Gets the catalog revision observed at the read barrier.</summary>
    public ulong CatalogRevision { get; }

    /// <summary>Gets the cluster to which this edit belongs.</summary>
    public Guid ClusterId { get; }

    /// <summary>Gets or sets the transfer ceiling between one and four, subject to tighter host limits.</summary>
    public int Concurrency { get; set; }

    /// <summary>Gets a value indicating whether repeated export failures stopped new batches. Correct the capacity issue before resuming with a policy edit.</summary>
    public bool ExpansionBlocked { get; }

    /// <summary>Gets a value indicating whether the last transfer has published and released its source.</summary>
    public bool ExpansionCompleted { get; }

    /// <summary>Gets the accepted expansion operation, including after its final release.</summary>
    public Guid? ExpansionOperation { get; }

    /// <summary>Gets the destination of the initial equal-share expansion, if accepted.</summary>
    public Guid? ExpansionTarget { get; }

    /// <summary>Gets or sets the hot threshold in basis points, above Low and below 10000.</summary>
    public int High { get; set; }

    /// <summary>Gets or sets a value indicating whether to request voluntary elections.</summary>
    public bool Leader { get; set; }

    /// <summary>Gets or sets the cold threshold in basis points, above zero and below High.</summary>
    public int Low { get; set; }

    /// <summary>Gets or sets a value indicating whether to consolidate cold neighbors.</summary>
    public bool Merge { get; set; }

    /// <summary>Gets the planner status or admission veto for this revision, or Unknown without a current sample.</summary>
    public string Observation { get; }

    /// <summary>Gets or sets a value indicating whether to calculate recommendations without scheduling them.</summary>
    public bool ObserveOnly { get; set; }

    /// <summary>Gets or sets a value indicating whether new plans are paused while accepted work drains.</summary>
    public bool Paused { get; set; }

    /// <summary>Gets the pending placement identifier, if any.</summary>
    public Guid? PendingOperation { get; }

    /// <summary>Gets the effective policy revision before local edits.</summary>
    public ulong PolicyRevision { get; }

    /// <summary>Gets or sets a value indicating whether to relocate replicas through joint consensus.</summary>
    public bool Replica { get; set; }

    /// <summary>Gets or sets a value indicating whether to split ranges for subsequent transfer.</summary>
    public bool Split { get; set; }

    /// <summary>Gets or sets a value indicating whether to transfer ranges.</summary>
    public bool Transfer { get; set; }

    /// <summary>Creates a request using the edited settings and the original catalog and policy revisions.</summary>
    /// <returns>The policy change to submit through <see cref="Cluster.ApplyPlacementAsync"/>.</returns>
    public ApplyPlacementRequest ToRequest() => new()
    {
        ClusterId = ClusterId,
        ExpectedCatalogRevision = CatalogRevision,
        ExpectedPolicyRevision = PolicyRevision,
        MaxConcurrentTransfers = Concurrency,
        LowThresholdBasisPoints = Low,
        HighThresholdBasisPoints = High,
        IsPaused = Paused,
        IsObserveOnly = ObserveOnly,
        AllowsLeaderTransfers = Leader,
        AllowsReplicaMoves = Replica,
        AllowsRangeTransfers = Transfer,
        AllowsRangeSplits = Split,
        AllowsRangeMerges = Merge,
    };

    internal RangeCatalogCommand? Update(CatalogCheckpoint current)
    {
        var next = new RangeCatalogPolicy(1, PolicyRevision, ObserveOnly, Paused, Low, High, Concurrency)
        {
            Execution = new RangePlacementExecution(Leader, Replica, Transfer, Split, Merge),
        };
        var edit = new PlacementEdit(ClusterId, CatalogRevision, next);
        _ = edit.Prepare(current, out var update);
        return update;
    }
}
