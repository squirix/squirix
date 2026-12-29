using System;
using System.Collections.Immutable;
using System.Text.Json.Serialization;

#if SQUIRIX_SERVER
namespace Squirix.Server.Clustering;
#else
namespace Squirix.Clustering;
#endif

/// <summary>Quorum-confirmed catalog facts with local replica observations from the reporting node.</summary>
public sealed partial class ConfirmedTopology
{
    private ConfirmedTopology(Topology source, ulong catalogRevision, ulong rangeMapRevision, ReplicaGroup metadataGroup)
    {
        Source = source;
        CatalogRevision = catalogRevision;
        RangeMapRevision = rangeMapRevision;
        MetadataGroup = metadataGroup;
    }

    /// <summary>Gets the catalog revision confirmed by the leader.</summary>
    [JsonInclude]
    public ulong CatalogRevision { get; internal init; }

    /// <summary>Gets the published range map revision at this catalog revision.</summary>
    [JsonInclude]
    public ulong RangeMapRevision { get; internal init; }

    /// <summary>Gets the replica group that maintains the catalog.</summary>
    [JsonInclude]
    public ReplicaGroup MetadataGroup { get; internal init; }

    /// <inheritdoc cref="Topology.ClusterId"/>
    [JsonIgnore]
    public Guid ClusterId => Source.ClusterId;

    /// <inheritdoc cref="Topology.ReportingNodeId"/>
    [JsonIgnore]
    public string ReportingNodeId => Source.ReportingNodeId;

    /// <inheritdoc cref="Topology.ReportingNodeIncarnation"/>
    [JsonIgnore]
    public Guid ReportingNodeIncarnation => Source.ReportingNodeIncarnation;

    /// <inheritdoc cref="Topology.ReplicaCount"/>
    [JsonIgnore]
    public int ReplicaCount => Source.ReplicaCount;

    /// <inheritdoc cref="Topology.Members"/>
    [JsonIgnore]
    public ImmutableArray<Member> Members => Source.Members;

    /// <inheritdoc cref="Topology.DataGroups"/>
    [JsonIgnore]
    public ImmutableArray<ReplicaGroup> DataGroups => Source.DataGroups;

    /// <inheritdoc cref="Topology.Ranges"/>
    [JsonIgnore]
    public ImmutableArray<KeyRange> Ranges => Source.Ranges;

    /// <inheritdoc cref="Topology.HasRangeOverlays"/>
    [JsonIgnore]
    public bool HasRangeOverlays => Source.HasRangeOverlays;

    [JsonInclude]
    internal Topology Source { get; init; }
}
