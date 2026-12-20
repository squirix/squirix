using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Runtime.Contracts;
using Squirix.Transport.Wire;

namespace Squirix.Server.Node.Services;

internal sealed partial class CatalogRespSlotAuthority : IRespRangeAuthority
{
    public bool UsesRanges => _catalog.Current?.Ranges != null;

    public ValueTask<RespRangeRoute?> ResolveRangeAsync(string[] keys, CancellationToken token) =>
        ResolveRangeAsync(keys, () => _catalog.Current, _leaders, _observer.ObserveLeaderAsync, token);

    internal static async ValueTask<RespRangeRoute?> ResolveRangeAsync(
        string[] keys, Func<CatalogCheckpoint?> catalog, IGroupLeaderTable leaders,
        Func<CatalogGroupPlacement, CancellationToken, Task<LeaderRoute?>> observe, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        const string cache = "resp";
        if (catalog() is not { Ranges: not null } view || keys.Length == 0 ||
            !NativeRangeAuthority.TryResolve(view, cache, keys[0], out var owner))
            return null;

        for (var i = 1; i < keys.Length; i++)
        {
            if (!NativeRangeAuthority.TryResolve(view, cache, keys[i], out var other))
                return null;
            if (owner.Parent.Id != other.Parent.Id)
                throw new ServerCallException(FrameStatus.FailedPrecondition, AtomicSlotContract.CrossSlotDetail);
        }

        var placement = owner.Placement;
        string? destination = null;
        if (!leaders.HasLocalAuthority(placement.StorageId, out var term))
        {
            var group = placement.StorageId;
            var known = leaders.TryGetLeader(group, out var cached) || leaders.TryGetLearnedLeader(group, out cached);
            var leader = known && cached.Term >= 2 && placement.EffectiveVoters.AsSpan().Contains(cached.NodeId)
                ? cached
                : await observe(placement, token).ConfigureAwait(false);
            if (leader is not { } route || !placement.EffectiveVoters.AsSpan().Contains(route.NodeId))
                return null;

            destination = route.NodeId;
            term = route.Term;
        }

        var hint = owner.Hint(view.ClusterId, term);
        var current = catalog();
        if (term < 2 || !NativeRangeAuthority.Matches(current, cache, keys[0], hint) ||
            (keys.Length > 1 && !ReplicaAtomicRemove.MatchesNative(current, cache, keys, keys[0], hint)))
            return null;

        if (destination != null)
            leaders.Learn(placement.StorageId, new LeaderRoute(destination, term));
        return new RespRangeRoute(destination, hint);
    }
}
