using System;
using System.Collections.Immutable;
using System.Text.Json.Serialization;

#if SQUIRIX_SERVER
namespace Squirix.Server.Clustering;
#else
namespace Squirix.Clustering;
#endif

/// <summary>Committed catalog facts and independent observations made by one reporting node.</summary>
public sealed class Topology
{
    [JsonConstructor]
    internal Topology()
    {
    }

    /// <summary>Gets the persistent cluster identifier.</summary>
    [JsonInclude]
    public Guid ClusterId { get; internal init; }

    /// <summary>Gets the applied revision, or null before membership is available.</summary>
    [JsonInclude]
    public ulong? CatalogRevision { get; internal init; }

    /// <summary>Gets the identifier of the reporting server.</summary>
    [JsonInclude]
    public string ReportingNodeId { get; internal init; } = string.Empty;

    /// <summary>Gets the volume identity of the reporting server.</summary>
    [JsonInclude]
    public Guid ReportingNodeIncarnation { get; internal init; }

    /// <summary>Gets the configured number of data replicas.</summary>
    [JsonInclude]
    public int ReplicaCount { get; internal init; }

    /// <summary>Gets the active catalog members, including nodes being drained.</summary>
    [JsonInclude]
    public ImmutableArray<Member> Members { get; internal init; }

    /// <summary>Gets the replica group that maintains the catalog, or null before catalog initialization.</summary>
    [JsonInclude]
    public ReplicaGroup? MetadataGroup { get; internal init; }

    /// <summary>Gets the declared data groups excluding retired groups.</summary>
    [JsonInclude]
    public ImmutableArray<ReplicaGroup> DataGroups { get; internal init; }

    /// <summary>Gets the published map revision, or null before publication.</summary>
    [JsonInclude]
    public ulong? RangeMapRevision { get; internal init; }

    /// <summary>Gets the published base intervals in key order, excluding partial transfer overlays.</summary>
    [JsonInclude]
    public ImmutableArray<KeyRange> Ranges { get; internal init; }

    /// <summary>Gets a value indicating whether partial transfers require additional routing information.</summary>
    [JsonInclude]
    public bool HasRangeOverlays { get; internal init; }
}
