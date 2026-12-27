using System;
using System.Collections.Immutable;

namespace Squirix.Server;

/// <summary>Committed catalog facts and independent observations made by one reporting node.</summary>
public sealed class ClusterTopology
{
    internal ClusterTopology()
    {
    }

    /// <summary>Gets the persistent cluster identifier.</summary>
    public Guid ClusterId { get; internal init; }

    /// <summary>Gets the applied revision, or null before membership is available.</summary>
    public ulong? CatalogRevision { get; internal init; }

    /// <summary>Gets a value indicating whether the reporting leader confirmed the catalog through a fresh quorum barrier.</summary>
    public bool IsCatalogConfirmed { get; internal init; }

    /// <summary>Gets the identifier of the reporting server.</summary>
    public string ReportingNodeId { get; internal init; } = string.Empty;

    /// <summary>Gets the volume identity of the reporting server.</summary>
    public Guid ReportingNodeIncarnation { get; internal init; }

    /// <summary>Gets the configured number of data replicas.</summary>
    public int ReplicaCount { get; internal init; }

    /// <summary>Gets the active catalog members, including nodes being drained.</summary>
    public ImmutableArray<ClusterMember> Members { get; internal init; }

    /// <summary>Gets the replica group that maintains the catalog, or null before catalog initialization.</summary>
    public ReplicaGroup? MetadataGroup { get; internal init; }

    /// <summary>Gets the declared data groups excluding retired groups.</summary>
    public ImmutableArray<ReplicaGroup> DataGroups { get; internal init; }

    /// <summary>Gets the published map revision, or null before publication.</summary>
    public ulong? RangeMapRevision { get; internal init; }

    /// <summary>Gets the published base intervals in key order, excluding partial transfer overlays.</summary>
    public ImmutableArray<ClusterRange> Ranges { get; internal init; }

    /// <summary>Gets a value indicating whether partial transfers require additional routing information.</summary>
    public bool HasRangeOverlays { get; internal init; }
}
