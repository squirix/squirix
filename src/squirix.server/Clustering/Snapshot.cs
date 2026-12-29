using System.Collections.Immutable;
using System.Threading;
using Squirix.Server.ClusterRuntime.Dynamic;

namespace Squirix.Server.Clustering;

public sealed partial class Snapshot
{
    internal Snapshot(Topology topology, CatalogCheckpoint? checkpoint, string eventCursor, CancellationToken token)
    {
        EventCursor = eventCursor;
        Topology = topology;
        if (checkpoint is not { Membership: { } members, Ranges.Metadata: { } metadata })
        {
            ActiveRangeChanges = [];
            PartialTransfers = [];
            return;
        }

        Placement = new PlacementSnapshot(checkpoint, members, token);
        Expansion = metadata.Expansion is { } expansion ? new Expansion(expansion, metadata) : null;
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
}
