using System;
using System.Text.Json.Serialization;

#if SQUIRIX_SERVER
namespace Squirix.Server.Clustering;
#else
namespace Squirix.Clustering;
#endif

/// <summary>A detached policy edit based on a quorum-confirmed catalog revision. Do not edit concurrently.</summary>
public sealed partial class PlacementPolicy
{
    /// <summary>Gets the catalog revision observed at the read barrier.</summary>
    [JsonInclude]
    public ulong CatalogRevision { get; internal init; }

    /// <summary>Gets the cluster to which this edit belongs.</summary>
    [JsonInclude]
    public Guid ClusterId { get; internal init; }

    /// <summary>Gets or sets the transfer ceiling between one and four, subject to tighter host limits.</summary>
    public int MaxConcurrentTransfers { get; set; }

    /// <summary>Gets a value indicating whether repeated export failures stopped new batches. Correct the capacity issue before resuming with a policy edit.</summary>
    [JsonInclude]
    public bool ExpansionBlocked { get; internal init; }

    /// <summary>Gets a value indicating whether the last transfer has published and released its source.</summary>
    [JsonInclude]
    public bool ExpansionCompleted { get; internal init; }

    /// <summary>Gets the accepted expansion operation, including after its final release.</summary>
    [JsonInclude]
    public Guid? ExpansionOperation { get; internal init; }

    /// <summary>Gets the destination of the initial equal-share expansion, if accepted.</summary>
    [JsonInclude]
    public Guid? ExpansionTarget { get; internal init; }

    /// <summary>Gets or sets the hot threshold in basis points, above LowThresholdBasisPoints and below 10000.</summary>
    public int HighThresholdBasisPoints { get; set; }

    /// <summary>Gets or sets a value indicating whether to request voluntary elections.</summary>
    public bool AllowsLeaderTransfers { get; set; }

    /// <summary>Gets or sets the cold threshold in basis points, above zero and below HighThresholdBasisPoints.</summary>
    public int LowThresholdBasisPoints { get; set; }

    /// <summary>Gets or sets a value indicating whether to consolidate cold neighbors.</summary>
    public bool AllowsRangeMerges { get; set; }

    /// <summary>Gets the planner status or admission veto for this revision, or Unknown without a current sample.</summary>
    [JsonInclude]
    public string Observation { get; internal init; }

    /// <summary>Gets or sets a value indicating whether to calculate recommendations without scheduling them.</summary>
    public bool IsObserveOnly { get; set; }

    /// <summary>Gets or sets a value indicating whether new plans are paused while accepted work drains.</summary>
    public bool IsPaused { get; set; }

    /// <summary>Gets the pending placement identifier, if any.</summary>
    [JsonInclude]
    public Guid? PendingOperation { get; internal init; }

    /// <summary>Gets the effective policy revision before local edits.</summary>
    [JsonInclude]
    public ulong PolicyRevision { get; internal init; }

    /// <summary>Gets or sets a value indicating whether to relocate replicas through joint consensus.</summary>
    public bool AllowsReplicaMoves { get; set; }

    /// <summary>Gets or sets a value indicating whether to split ranges for subsequent transfer.</summary>
    public bool AllowsRangeSplits { get; set; }

    /// <summary>Gets or sets a value indicating whether to transfer ranges.</summary>
    public bool AllowsRangeTransfers { get; set; }

    /// <summary>Creates a request using the edited settings and the original catalog and policy revisions.</summary>
    /// <returns>The policy change to submit through <see cref="Cluster.SetPlacementPolicyAsync(SetPlacementPolicyRequest, System.Threading.CancellationToken)"/>.</returns>
    internal SetPlacementPolicyRequest ToRequest() => new()
    {
        ClusterId = ClusterId,
        ExpectedCatalogRevision = CatalogRevision,
        ExpectedPolicyRevision = PolicyRevision,
        MaxConcurrentTransfers = MaxConcurrentTransfers,
        LowThresholdBasisPoints = LowThresholdBasisPoints,
        HighThresholdBasisPoints = HighThresholdBasisPoints,
        IsPaused = IsPaused,
        IsObserveOnly = IsObserveOnly,
        AllowsLeaderTransfers = AllowsLeaderTransfers,
        AllowsReplicaMoves = AllowsReplicaMoves,
        AllowsRangeTransfers = AllowsRangeTransfers,
        AllowsRangeSplits = AllowsRangeSplits,
        AllowsRangeMerges = AllowsRangeMerges,
    };
}
