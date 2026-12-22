using System;
using System.Text;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Transport.Wire;

namespace Squirix.Server.Node.Services;

/// <summary>Resolves published ownership only. Election authority and the applied prefix are checked separately.</summary>
internal readonly record struct NativeRangeAuthority(
    RangeRoute Parent, CatalogGroupPlacement Placement, ulong Configuration, Guid Attempt, ulong Hash)
{
    internal static bool Matches(CatalogCheckpoint? state, string cache, string key, ClusterDirectHint hint, bool requireHash = true) =>
        state != null && hint.Range is { } stamp && state.ClusterId == stamp.Cluster &&
        (stamp.ClearRevision == 0 || (stamp.ClearRevision == state.Revision && !HasPendingChanges(state))) &&
        TryResolve(state, cache, key, out var owner) &&
        (!requireHash || owner.Hash == stamp.Hash) && owner.Parent.Id == stamp.RangeId &&
        owner.Parent.Epoch == hint.Epoch && owner.Configuration == stamp.Configuration &&
        owner.Attempt == stamp.Attempt && hint.Asking == (owner.Attempt != Guid.Empty) &&
        string.Equals(owner.Placement.StorageId, hint.GroupId, StringComparison.Ordinal);

    internal static bool HasPendingChanges(CatalogCheckpoint state)
    {
        if (state.Ranges == null)
            return !state.Transfers.IsEmpty;
        // A released split or batch can leave no active decision while the expansion still owns the map.
        if (state.Ranges.Metadata.Expansion is { Completed: 0 } || !state.Ranges.Metadata.Overlays.IsEmpty)
            return true;
        foreach (var item in state.Ranges.Metadata.Decisions)
        {
            if (item.Released == 0)
                return true;
        }

        return false;
    }

    internal static bool TryResolve(CatalogCheckpoint state, string cache, string key, out NativeRangeAuthority owner)
    {
        owner = default;
        if (state.Ranges is not { Revision: > 0 } ranges || state.Groups == null)
            return false;

        var hash = RangePartitioner.Hash(key);
        int start = 0;
        int end = ranges.Routes.Length;
        while (start < end)
        {
            int middle = start + ((end - start) / 2);
            if (ranges.Routes[middle].End <= hash)
                start = middle + 1;
            else
                end = middle;
        }

        if (start == ranges.Routes.Length || ranges.Routes[start].Start > hash)
            return false;

        var parent = ranges.Routes[start];
        var group = parent.Owner;
        var attempt = Guid.Empty;
        foreach (var overlay in ranges.Metadata.Overlays)
        {
            if (overlay.Parent != parent.Id)
                continue;

            var through = RangePartitioner.Hash(overlay.Key);
            if (hash > through || (hash == through && RangeTupleComparer.Compare(
                hash, Encoding.UTF8.GetBytes(cache), Encoding.UTF8.GetBytes(key),
                through, Encoding.UTF8.GetBytes(overlay.Namespace), Encoding.UTF8.GetBytes(overlay.Key)) > 0))
                continue;

            group = overlay.Target;
            attempt = overlay.Attempt;
            break;
        }

        if (RangeGroupLifecycle.IsRetired(state, group) ||
            state.Groups.FindPlacement(group) is not { Proof: { } proof } placement)
            return false;

        owner = new(parent, placement, placement.EffectivePromotion?.ConfigurationIndex ?? proof.ConfigurationIndex, attempt, hash);
        return true;
    }

    internal ClusterDirectHint Hint(Guid cluster, ulong term) =>
        new(Placement.StorageId, Parent.Epoch, term, Attempt != Guid.Empty)
        {
            Range = new(cluster, Parent.Id, Configuration, Attempt, Hash),
        };
}
