using System.Collections.Immutable;
using System.Text.Json.Serialization;
using System.Threading;
using Squirix.Server.Cluster.Dynamic;

namespace Squirix.Server;

/// <summary>Published routing, placement and progress at a single catalog revision.</summary>
public sealed class ClusterSnapshot
{
    internal ClusterSnapshot(ClusterTopology topology, CatalogCheckpoint? checkpoint, string eventCursor, CancellationToken token)
    {
        EventCursor = eventCursor;
        Topology = topology;
        if (checkpoint is not { Membership: { } members, Ranges.Metadata: { } metadata })
        {
            ActiveRangeChanges = [];
            PartialTransfers = [];
            return;
        }

        Placement = new PlacementSnapshot(metadata, members, token);
        Expansion = metadata.Expansion is { } expansion ? new ClusterExpansion(expansion, metadata) : null;
        Removal = metadata.Removal is { } removal ? new NodeRemovalProgress(removal, checkpoint) : null;
        var changes = ImmutableArray.CreateBuilder<RangeTransition>();
        foreach (var item in metadata.Decisions)
        {
            token.ThrowIfCancellationRequested();
            if (item.Released == 0)
                changes.Add(new RangeTransition(item, token));
        }

        ActiveRangeChanges = changes.ToImmutable();
        var prefixes = ImmutableArray.CreateBuilder<PartialTransfer>(metadata.Overlays.Length);
        foreach (var overlay in metadata.Overlays)
        {
            token.ThrowIfCancellationRequested();
            prefixes.Add(new PartialTransfer(in overlay));
        }

        PartialTransfers = prefixes.MoveToImmutable();
    }

    /// <summary>Gets the opaque local event cursor captured before reading this snapshot. A restart requires a fresh snapshot.</summary>
    [JsonIgnore]
    public string EventCursor { get; }

    /// <summary>Gets the membership, replica observations and published base routes.</summary>
    public ClusterTopology Topology { get; }

    /// <summary>Gets the placement policy and budget once initialized.</summary>
    public PlacementSnapshot? Placement { get; }

    /// <summary>Gets the retained expansion, if any.</summary>
    public ClusterExpansion? Expansion { get; }

    /// <summary>Gets the ongoing node removal, if any.</summary>
    public NodeRemovalProgress? Removal { get; }

    /// <summary>Gets the unreleased changes in catalog order.</summary>
    public ImmutableArray<RangeTransition> ActiveRangeChanges { get; }

    /// <summary>Gets the published prefixes still in effect, including released batches.</summary>
    public ImmutableArray<PartialTransfer> PartialTransfers { get; }
}
