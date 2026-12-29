using System;
using System.Collections.Immutable;
using System.Text.Json.Serialization;

#if SQUIRIX_SERVER
namespace Squirix.Server.Clustering;
#else
namespace Squirix.Clustering;
#endif

/// <summary>A quorum-confirmed catalog revision with the placement policy used for command preconditions.</summary>
public sealed class ConfirmedSnapshot
{
#if !SQUIRIX_SERVER
    [JsonConstructor]
    internal ConfirmedSnapshot(Snapshot source, PlacementSnapshot placement, ConfirmedTopology topology)
    {
        Source = source;
        Placement = placement;
        Topology = topology;
    }
#endif

    internal ConfirmedSnapshot(Snapshot snapshot, ConfirmedTopology topology, PlacementSnapshot placement)
    {
        Source = snapshot;
        Topology = topology;
        Placement = placement;
    }

    /// <summary>Gets the persistent cluster identity.</summary>
    [JsonIgnore]
    public Guid ClusterId => Topology.ClusterId;

    /// <summary>Gets the confirmed catalog revision to use for conditional commands.</summary>
    [JsonIgnore]
    public ulong CatalogRevision => Topology.CatalogRevision;

    /// <summary>Gets the policy and budgets at the confirmed revision.</summary>
    [JsonInclude]
    public PlacementSnapshot Placement { get; internal init; }

    /// <inheritdoc cref="Snapshot.Topology"/>
    [JsonInclude]
    public ConfirmedTopology Topology { get; internal init; }

    /// <inheritdoc cref="Snapshot.EventCursor"/>
    [JsonIgnore]
    public string EventCursor => Source.EventCursor;

    /// <inheritdoc cref="Snapshot.Expansion"/>
    [JsonIgnore]
    public Expansion? Expansion => Source.Expansion;

    /// <inheritdoc cref="Snapshot.Removal"/>
    [JsonIgnore]
    public NodeRemovalProgress? Removal => Source.Removal;

    /// <inheritdoc cref="Snapshot.ActiveRangeChanges"/>
    [JsonIgnore]
    public ImmutableArray<RangeTransition> ActiveRangeChanges => Source.ActiveRangeChanges;

    /// <inheritdoc cref="Snapshot.PartialTransfers"/>
    [JsonIgnore]
    public ImmutableArray<PartialTransfer> PartialTransfers => Source.PartialTransfers;

    [JsonInclude]
    internal Snapshot Source { get; init; }
}
