using System;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Observability;
using Squirix.Server.Runtime.Contracts;
using Squirix.Transport.Wire;

namespace Squirix.Server.Node.Services;

/// <summary>Applies the same committed cursor used by native key routing and sends Redis clients to the serving leader.</summary>
internal sealed class CatalogRespSlotAuthority : IRespSlotAuthority
{
    private readonly CatalogHostState _catalog;
    private readonly IGroupLeaderTable _leaders;
    private readonly CatalogLearnerProofObserver _observer;
    private readonly OwnerRouteMetrics _metrics;

    internal CatalogRespSlotAuthority(CatalogHostState catalog, IGroupLeaderTable leaders, CatalogLearnerProofObserver observer, OwnerRouteMetrics metrics)
    {
        _catalog = catalog;
        _leaders = leaders;
        _observer = observer;
        _metrics = metrics;
    }

    public ValueTask<RespSlotRoute> ResolveAsync(string cache, string key, bool asking, CancellationToken cancellationToken)
    {
        _metrics.RespRequests?.Add(1);
        var slot = RedisHashSlot.GetSlot(key);
        if (_catalog.Current is not { Slots: { } slots, Groups: { } groups, Membership: { } members } view)
            return ValueTask.FromResult(new RespSlotRoute(RespSlotRouteKind.Retry, slot));

        var transfer = CatalogTransferLedger.Find(view.Transfers, slot);
        var movedInterval = transfer?.Cursor is { } cursor && cursor.IsAfter(HandoffBoundary.FromKey(cache, Encoding.UTF8.GetBytes(key)));
        var group = movedInterval ? transfer!.Target : slots.Find(slot).GroupId;
        var placement = groups.FindPlacement(group)!;
        return (!movedInterval || asking) && _leaders.HasLocalAuthority(placement.StorageId, out _)
            ? ValueTask.FromResult(new RespSlotRoute(RespSlotRouteKind.Local, slot, placement.StorageId))
            : ResolveRedirectAsync(placement, members, slot, movedInterval, cancellationToken);
    }

    private async ValueTask<RespSlotRoute> ResolveRedirectAsync(
        CatalogGroupPlacement placement, CatalogMembership members, int slot, bool movedInterval, CancellationToken token)
    {
        var leader = _leaders.TryGetLeader(placement.StorageId, out var route) && placement.EffectiveVoters.AsSpan().Contains(route.NodeId)
            ? route
            : await _observer.ObserveLeaderAsync(placement, token).ConfigureAwait(false);
        var destination = leader is { } known ? members.FindNode(known.NodeId)?.RespAddress : null;
        if (destination == null)
            return new RespSlotRoute(RespSlotRouteKind.Retry, slot);

        _metrics.RespRedirects?.Add(1);
        var kind = movedInterval ? RespSlotRouteKind.Ask : RespSlotRouteKind.Moved;
        return new RespSlotRoute(kind, slot, Address: destination);
    }
}
