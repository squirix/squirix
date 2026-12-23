using System;
using System.Text;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Primitives;

namespace Squirix.Server.Node.Services;

/// <summary>Resolves published ownership only. Election authority and the applied prefix are checked separately.</summary>
/// <param name="Parent">Published range descriptor.</param>
/// <param name="Placement">Placement of the owning group.</param>
/// <param name="Configuration">Expected membership configuration.</param>
/// <param name="Attempt">Transfer attempt identifier.</param>
/// <param name="Hash">Key routing hash.</param>
internal readonly record struct NativeRangeAuthority(
    RangeRoute Parent, CatalogGroupPlacement Placement, ulong Configuration, Guid Attempt, ulong Hash)
{
    internal static bool Matches(CatalogCheckpoint? state, string cache, string key, in ClusterDirectHint hint, bool requireHash = true) =>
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
            return false;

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
        if (FindParent(ranges.Routes.AsSpan(), hash) is not { } parent)
            return false;
        var group = parent.Owner;
        var attempt = Guid.Empty;
        foreach (var overlay in ranges.Metadata.Overlays)
        {
            if (overlay.Parent != parent.Id)
                continue;

            var through = RangePartitioner.Hash(overlay.Key);
            if (hash > through || (hash == through && RangeTupleComparer.Compare(
                hash,
                Encoding.UTF8.GetBytes(cache),
                Encoding.UTF8.GetBytes(key),
                through,
                Encoding.UTF8.GetBytes(overlay.Namespace),
                Encoding.UTF8.GetBytes(overlay.Key)) > 0))
                continue;

            group = overlay.Target;
            attempt = overlay.Attempt;
            break;
        }

        if (RangeGroupLifecycle.IsRetired(state, group) ||
            state.Groups.FindPlacement(group) is not { Proof: { } proof } placement)
            return false;

        owner = new NativeRangeAuthority(parent, placement, placement.EffectivePromotion?.ConfigurationIndex ?? proof.ConfigurationIndex, attempt, hash);
        return true;
    }

    internal ClusterDirectHint Hint(Guid cluster, ulong term) =>
        new(Placement.StorageId, Parent.Epoch, term, Attempt != Guid.Empty)
        {
            Range = new NativeRangeStamp(cluster, Parent.Id, Configuration, Attempt, Hash),
        };

    private static RangeRoute? FindParent(ReadOnlySpan<RangeRoute> routes, ulong hash)
    {
        var start = 0;
        var end = routes.Length;
        while (start < end)
        {
            var middle = start + ((end - start) / 2);
            if (routes[middle].End <= hash)
                start = middle + 1;
            else
                end = middle;
        }

        return start == routes.Length || routes[start].Start > hash ? null : routes[start];
    }
}
