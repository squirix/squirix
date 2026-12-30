using System;

#if SQUIRIX_SERVER
namespace Squirix.Server.Clustering;
#else
namespace Squirix.Clustering;
#endif

/// <summary>Replaces all placement settings at the two expected revisions.</summary>
public sealed class SetPlacementPolicyRequest
{
    /// <summary>Gets the expected cluster identifier.</summary>
    public required Guid ClusterId { get; init; }

    /// <summary>Gets the catalog revision on which the edit is based.</summary>
    public required ulong ExpectedCatalogRevision { get; init; }

    /// <summary>Gets the policy revision on which the edit is based.</summary>
    public required ulong ExpectedPolicyRevision { get; init; }

    /// <summary>Gets the configured transfer ceiling before individual host limits.</summary>
    public required int MaxConcurrentTransfers { get; init; }

    /// <summary>Gets the cold threshold in basis points.</summary>
    public required int LowThresholdBasisPoints { get; init; }

    /// <summary>Gets the hot threshold in basis points.</summary>
    public required int HighThresholdBasisPoints { get; init; }

    /// <summary>Gets a value indicating whether new plans are paused.</summary>
    public required bool IsPaused { get; init; }

    /// <summary>Gets a value indicating whether the planner only recommends changes.</summary>
    public required bool IsObserveOnly { get; init; }

    /// <summary>Gets a value indicating whether the policy enables leader transfers.</summary>
    public required bool AllowsLeaderTransfers { get; init; }

    /// <summary>Gets a value indicating whether the policy enables replica moves.</summary>
    public required bool AllowsReplicaMoves { get; init; }

    /// <summary>Gets a value indicating whether the policy enables range transfers.</summary>
    public required bool AllowsRangeTransfers { get; init; }

    /// <summary>Gets a value indicating whether the policy enables splitting ranges.</summary>
    public required bool AllowsRangeSplits { get; init; }

    /// <summary>Gets a value indicating whether the policy enables merging ranges.</summary>
    public required bool AllowsRangeMerges { get; init; }
}
