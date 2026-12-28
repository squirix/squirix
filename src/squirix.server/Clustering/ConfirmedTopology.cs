using System;
using System.Collections.Immutable;
using Squirix.Server.Node.Services;

namespace Squirix.Server.Clustering;

/// <summary>Quorum-confirmed catalog facts with local replica observations from the reporting node.</summary>
public sealed class ConfirmedTopology
{
    private ConfirmedTopology(Topology source, ulong catalogRevision, ulong rangeMapRevision, ReplicaGroup metadataGroup)
    {
        Source = source;
        CatalogRevision = catalogRevision;
        RangeMapRevision = rangeMapRevision;
        MetadataGroup = metadataGroup;
    }

    /// <summary>Gets the catalog revision confirmed by the leader.</summary>
    public ulong CatalogRevision { get; }

    /// <summary>Gets the published range map revision at this catalog revision.</summary>
    public ulong RangeMapRevision { get; }

    /// <summary>Gets the replica group that maintains the catalog.</summary>
    public ReplicaGroup MetadataGroup { get; }

    /// <inheritdoc cref="Topology.ClusterId"/>
    public Guid ClusterId => Source.ClusterId;

    /// <inheritdoc cref="Topology.ReportingNodeId"/>
    public string ReportingNodeId => Source.ReportingNodeId;

    /// <inheritdoc cref="Topology.ReportingNodeIncarnation"/>
    public Guid ReportingNodeIncarnation => Source.ReportingNodeIncarnation;

    /// <inheritdoc cref="Topology.ReplicaCount"/>
    public int ReplicaCount => Source.ReplicaCount;

    /// <inheritdoc cref="Topology.Members"/>
    public ImmutableArray<Member> Members => Source.Members;

    /// <inheritdoc cref="Topology.DataGroups"/>
    public ImmutableArray<ReplicaGroup> DataGroups => Source.DataGroups;

    /// <inheritdoc cref="Topology.Ranges"/>
    public ImmutableArray<KeyRange> Ranges => Source.Ranges;

    /// <inheritdoc cref="Topology.HasRangeOverlays"/>
    public bool HasRangeOverlays => Source.HasRangeOverlays;

    internal Topology Source { get; }

    internal static ConfirmedTopology? Create(ClusterReadView view)
    {
        if (!view.IsTopologyConfirmed || view.Topology is not { MetadataGroup: { } metadata } topology ||
            topology.CatalogRevision is not { } revision || topology.RangeMapRevision is not { } map)
            return null;

        var checkpoint = view.Checkpoint;
        return checkpoint?.Revision == revision && checkpoint.Ranges?.Revision == map
            ? new ConfirmedTopology(topology, revision, map, metadata)
            : null;
    }
}
