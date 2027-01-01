using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Logging;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Observability;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Threading;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Primitives;

namespace Squirix.Server.Node.Services;

/// <summary>Resolves committed ranges and forwards RESP commands to the serving leader at most once.</summary>
internal sealed class CatalogRespRangeAuthority : IRespRangeAuthority
{
    private static readonly LogEvent ResolutionFailed = new(
        5015,
        nameof(ResolutionFailed),
        "RESP route unresolved node={Node} group={Group} reason={Reason}");

    private readonly CatalogHostState _catalog;
    private readonly TimeProvider _clock;
    private readonly IGroupLeaderTable _leaders;
    private readonly IServerLogger _logger;
    private readonly OwnerRouteMetrics _metrics;
    private readonly Func<CatalogGroupPlacement, CancellationToken, Task<LeaderRoute?>> _observe;
    private readonly IServerClientPool _peers;
    private readonly Action<string, string?> _report;

    internal CatalogRespRangeAuthority(
        CatalogHostState catalog,
        IGroupLeaderTable leaders,
        CatalogLearnerProofObserver observer,
        OwnerRouteMetrics metrics,
        IServerClientPool peers,
        TimeProvider clock,
        IServerLogger logger)
    {
        _catalog = catalog;
        _leaders = leaders;
        _observe = observer.ObserveLeaderAsync;
        _metrics = metrics;
        _peers = peers;
        _clock = clock;
        _logger = logger;
        _report = ReportMissing;
    }

    public async Task<RespForwardReply> ForwardAsync(string nodeId, RespForwardFrame frame, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        RespPeerTransport.RequireAdmission(_catalog.Serving, _catalog.LocalNodeId, nodeId, frame);
        _metrics.OwnerForwards?.Add(1);
        var route = new LeaderRoute(nodeId, frame.Hint.Term);
        var retain = false;
        try
        {
            var reply = await RespPeerTransport.SendAsync(_peers, _clock, nodeId, frame, token).ConfigureAwait(false);
            retain = !reply.Payload.AsSpan().StartsWith("-TRYAGAIN "u8) && !reply.Payload.AsSpan().StartsWith("-ERR cache operation unavailable"u8);
            return reply;
        }
        finally
        {
            // Refutation affects subsequent calls only. Never resend this command.
            if (!retain && !token.IsCancellationRequested)
                _leaders.Refute(frame.Hint.GroupId, in route);
        }
    }

    public ValueTask<RespRangeRoute?> ResolveRangeAsync(string[] keys, CancellationToken token) => ResolveRangeAsync(
        keys,
        _catalog.LocalNodeId,
        () => _catalog.Serving,
        _leaders,
        _observe,
        token,
        _report);

    internal static async ValueTask<RespRangeRoute?> ResolveRangeAsync(
        string[] keys,
        string localNodeId,
        Func<CatalogCheckpoint?> catalog,
        IGroupLeaderTable leaders,
        Func<CatalogGroupPlacement, CancellationToken, Task<LeaderRoute?>> observe,
        CancellationToken token,
        Action<string, string?>? report = null)
    {
        token.ThrowIfCancellationRequested();
        const string cache = "resp";
        if (catalog() is not { Ranges: not null } view)
            return Missing("catalog-not-serving");
        if (keys.Length == 0 || !NativeRangeAuthority.TryResolve(view, cache, keys[0], out var owner))
            return Missing("owner-unresolved");

        if (!SameParent(view, cache, keys, owner.Parent.Id))
            return Missing("parent-mismatch");

        var placement = owner.Placement;
        string? destination = null;
        if (!leaders.HasLocalAuthority(placement.StorageId, out var term))
        {
            var leader = await ResolveLeaderAsync(leaders, placement, observe, token).ConfigureAwait(false);
            if (leader is not { } route)
                return Missing("leader-unknown", placement.StorageId);
            if (!placement.EffectiveVoters.AsSpan().Contains(route.NodeId))
                return Missing("leader-not-voter", placement.StorageId);

            // Discovery can observe our own election after the authority check. Retry with
            // fresh authority rather than forwarding to self or trusting a discovered term.
            if (string.Equals(route.NodeId, localNodeId, StringComparison.Ordinal))
                return Missing("self-without-authority", placement.StorageId);

            destination = route.NodeId;
            term = route.Term;
        }

        var hint = owner.Hint(view.ClusterId, term);
        var current = catalog();
        if (Mismatch(current, cache, keys, in hint) is { } reason)
            return Missing(reason, placement.StorageId);

        if (destination != null)
        {
            if (Fenced(current!, owner.Parent, cache, keys))
                return Missing("source-fenced", placement.StorageId);

            leaders.Learn(placement.StorageId, new LeaderRoute(destination, term));
        }

        return new RespRangeRoute(destination, hint);

        RespRangeRoute? Missing(string reason, string? group = null)
        {
            report?.Invoke(reason, group);
            return null;
        }
    }

    private static bool Fenced(CatalogCheckpoint current, in RangeRoute parent, string cache, string[] keys)
    {
        // A committed handoff has fenced the source. Before publication even a successful
        // forward cannot serve this interval. Reject locally before risking a lost reply.
        foreach (var decision in current.Ranges!.Metadata.Decisions)
        {
            var change = decision.Change;
            if (decision.Decision == 0 || decision.Aborted || decision.Published != 0 || !change.IsTransfer || change.Parents[0] != parent)
                continue;

            var transfer = RangeHandoffProof.Identity(current.ClusterId, change);
            foreach (var key in keys)
            {
                if (RangeServingPrefix.Inside(transfer, RangePartitioner.Hash(key), cache, key))
                    return true;
            }
        }

        return false;
    }

    private static string? Mismatch(CatalogCheckpoint? current, string cache, string[] keys, in ClusterDirectHint hint)
    {
        if (hint.Term < 2)
            return "term-not-ready";
        if (!NativeRangeAuthority.Matches(current, cache, keys[0], in hint))
            return "ownership-changed";
        var matches = keys.Length == 1 || ReplicaAtomicRemove.MatchesNative(current, cache, keys, keys[0], in hint);
        return matches ? null : "atomic-ownership-changed";
    }

    private static async ValueTask<LeaderRoute?> ResolveLeaderAsync(
        IGroupLeaderTable leaders,
        CatalogGroupPlacement placement,
        Func<CatalogGroupPlacement, CancellationToken, Task<LeaderRoute?>> observe,
        CancellationToken token)
    {
        var group = placement.StorageId;
        var known = leaders.TryGetLeader(group, out var cached) || leaders.TryGetLearnedLeader(group, out cached);
        return known && cached.Term >= 2 && placement.EffectiveVoters.AsSpan().Contains(cached.NodeId) ? cached : await observe(placement, token).ConfigureAwait(false);
    }

    private static bool SameParent(CatalogCheckpoint view, string cache, string[] keys, Guid parent)
    {
        for (var i = 1; i < keys.Length; i++)
        {
            if (!NativeRangeAuthority.TryResolve(view, cache, keys[i], out var other))
                return false;
            if (parent != other.Parent.Id)
                throw new ServerCallException(FrameStatus.FailedPrecondition, AtomicSlotContract.CrossSlotDetail);
        }

        return true;
    }

    private void ReportMissing(string reason, string? group)
    {
        _ = Isolated.Run(
            (_logger, _catalog, group, reason),
            static item =>
            {
                if (item._logger.IsEnabled(ServerLogLevel.Debug))
                    ResolutionFailed.Write(item._logger, ServerLogLevel.Debug, null, (item._catalog.LocalNodeId, item.group, item.reason));
            });
    }
}
