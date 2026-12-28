using System;
using System.Collections.Immutable;
using System.Text.Json.Serialization;

namespace Squirix.Server.Clustering;

/// <summary>A quorum-confirmed catalog revision with the placement policy used for command preconditions.</summary>
public sealed class ConfirmedSnapshot
{
    private readonly Snapshot _snapshot;

    internal ConfirmedSnapshot(Snapshot snapshot, ulong revision, PlacementSnapshot placement)
    {
        _snapshot = snapshot;
        CatalogRevision = revision;
        Placement = placement;
    }

    /// <summary>Gets the persistent cluster identity.</summary>
    public Guid ClusterId => Topology.ClusterId;

    /// <summary>Gets the confirmed catalog revision to use for conditional commands.</summary>
    public ulong CatalogRevision { get; }

    /// <summary>Gets the policy and budgets at the confirmed revision.</summary>
    public PlacementSnapshot Placement { get; }

    /// <inheritdoc cref="Snapshot.Topology"/>
    public Topology Topology => _snapshot.Topology;

    /// <inheritdoc cref="Snapshot.EventCursor"/>
    [JsonIgnore]
    public string EventCursor => _snapshot.EventCursor;

    /// <inheritdoc cref="Snapshot.Expansion"/>
    public Expansion? Expansion => _snapshot.Expansion;

    /// <inheritdoc cref="Snapshot.Removal"/>
    public NodeRemovalProgress? Removal => _snapshot.Removal;

    /// <inheritdoc cref="Snapshot.ActiveRangeChanges"/>
    public ImmutableArray<RangeTransition> ActiveRangeChanges => _snapshot.ActiveRangeChanges;

    /// <inheritdoc cref="Snapshot.PartialTransfers"/>
    public ImmutableArray<PartialTransfer> PartialTransfers => _snapshot.PartialTransfers;
}
