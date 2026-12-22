using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Observability;
using Squirix.Server.Runtime.Contracts;
using Squirix.Transport.Wire;

namespace Squirix.Server.Node.Services;

/// <summary>Resolves committed ranges and forwards RESP commands to the serving leader at most once.</summary>
internal sealed class CatalogRespRangeAuthority : IRespRangeAuthority
{
    private readonly CatalogHostState _catalog;
    private readonly IGroupLeaderTable _leaders;
    private readonly CatalogLearnerProofObserver _observer;
    private readonly OwnerRouteMetrics _metrics;
    private readonly IServerClientPool _peers;
    private readonly TimeProvider _clock;

    internal CatalogRespRangeAuthority(CatalogHostState catalog, IGroupLeaderTable leaders, CatalogLearnerProofObserver observer,
        OwnerRouteMetrics metrics, IServerClientPool peers, TimeProvider clock)
    {
        _catalog = catalog;
        _leaders = leaders;
        _observer = observer;
        _metrics = metrics;
        _peers = peers;
        _clock = clock;
    }

    public async Task<RespForwardReply> ForwardAsync(string nodeId, RespForwardFrame frame, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        RespPeerTransport.RequireAdmission(_catalog.Current, _catalog.LocalNodeId, nodeId, frame);
        _metrics.OwnerForwards?.Add(1);
        var route = new LeaderRoute(nodeId, frame.Hint.Term);
        var retain = false;
        try
        {
            var reply = await RespPeerTransport.SendAsync(_peers, _clock, nodeId, frame, token).ConfigureAwait(false);
            retain = !reply.Payload.AsSpan().StartsWith("-TRYAGAIN "u8) &&
                !reply.Payload.AsSpan().StartsWith("-ERR cache operation unavailable"u8);
            return reply;
        }
        finally
        {
            // Refutation affects subsequent calls only. Never resend this command.
            if (!retain && !token.IsCancellationRequested)
                _leaders.Refute(frame.Hint.GroupId, route);
        }
    }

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
        {
            // A committed handoff has fenced the source. Before publication even a successful
            // forward cannot serve this interval. Reject locally before risking a lost reply.
            foreach (var decision in current!.Ranges!.Metadata.Decisions)
            {
                var change = decision.Change;
                if (decision.Decision == 0 || decision.Aborted || decision.Published != 0 ||
                    !change.IsTransfer || change.Parents[0] != owner.Parent)
                    continue;

                var transfer = RangeHandoffProof.Identity(current.ClusterId, change);
                foreach (var key in keys)
                {
                    if (RangeServingPrefix.Inside(transfer, RangePartitioner.Hash(key), cache, key))
                        return null;
                }
            }

            leaders.Learn(placement.StorageId, new LeaderRoute(destination, term));
        }
        return new RespRangeRoute(destination, hint);
    }
}
