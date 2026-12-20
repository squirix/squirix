using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Errors;
using Squirix.Server.Runtime.Contracts;
using Squirix.Transport.Wire;

namespace Squirix.Server.Node.Services;

/// <summary>Checks native direct calls against committed catalog coordinates and elected data group authority.</summary>
internal sealed class CatalogNativeSlotAuthority : IClusterDirectAuthority
{
    private readonly Func<CatalogCheckpoint?> _catalog;
    private readonly Func<CatalogGroupPlacement, CancellationToken, Task<LeaderRoute?>> _observeLeader;
    private readonly IGroupLeaderTable _leaders;

    internal CatalogNativeSlotAuthority(
        Func<CatalogCheckpoint?> catalog, IGroupLeaderTable leaders, Func<CatalogGroupPlacement, CancellationToken, Task<LeaderRoute?>> observeLeader)
    {
        _catalog = catalog;
        _leaders = leaders;
        _observeLeader = observeLeader;
    }

    public async ValueTask EnsureLocalAsync(string cache, string key, string routedGroup, ClusterDirectHint hint, CancellationToken token)
    {
        var view = _catalog();
        if (view?.Groups == null || view.Membership == null)
            throw new ServerCallException(FrameStatus.Unavailable, ClusterNativeRedirect.RouteUnavailable);

        int slot = 0;
        CatalogGroupPlacement group;
        ClusterDirectHint expected;
        if (view.Ranges != null)
        {
            if (hint.Range is not { } stamp || stamp.Cluster != view.ClusterId ||
                !NativeRangeAuthority.TryResolve(view, cache, key, out var owner) || stamp.Hash != owner.Hash)
                throw ServerOpContract.SlotTransferInProgress();

            group = owner.Placement;
            expected = owner.Hint(view.ClusterId, hint.Term);
            if (stamp.ClearRevision != 0)
            {
                if (!NativeRangeAuthority.Matches(view, cache, key, hint))
                    throw new ServerCallException(FrameStatus.FailedPrecondition, ClusterScanContract.RevisionChangedDetail);
                expected = hint;
            }
        }
        else
        {
            if (hint.Range != null || view.Slots == null)
                throw ServerOpContract.SlotTransferInProgress();

            slot = RedisHashSlot.GetSlot(key);
            var stable = view.Slots.Find(slot);
            var transfer = CatalogTransferLedger.Find(view.Transfers, slot);
            var asking = transfer?.RoutesToTarget(cache, key) == true;
            group = view.Groups.FindPlacement(asking ? transfer!.Target : stable.GroupId)!;
            expected = new ClusterDirectHint(group.StorageId, stable.Epoch, hint.Term, asking);
        }

        if (!string.Equals(routedGroup, group.StorageId, StringComparison.Ordinal) || hint.Epoch > expected.Epoch)
            throw ServerOpContract.SlotTransferInProgress();

        if (hint == expected && _leaders.HasLocalAuthority(group.StorageId, out var term) && term == hint.Term)
            return;

        if (!_leaders.TryGetLeader(group.StorageId, out var leader) || leader.Term < 2 || !group.EffectiveVoters.AsSpan().Contains(leader.NodeId))
        {
            var observed = await _observeLeader(group, token).ConfigureAwait(false);
            token.ThrowIfCancellationRequested();
            if (observed is not { Term: >= 2 } remote || !group.EffectiveVoters.AsSpan().Contains(remote.NodeId) ||
                !StillCurrent(view, slot, group, cache, key, expected))
                throw new ServerCallException(FrameStatus.Unavailable, ClusterNativeRedirect.RouteUnavailable);

            leader = remote;
        }

        if (view.Membership.FindNode(leader.NodeId)?.NativeAddress is not { } address)
            throw new ServerCallException(FrameStatus.Unavailable, ClusterNativeRedirect.RouteUnavailable);

        if (string.Equals(hint.GroupId, group.StorageId, StringComparison.Ordinal) && hint.Term > leader.Term)
            throw new ServerCallException(FrameStatus.Unavailable, ClusterNativeRedirect.RouteUnavailable);

        var redirect = new ClusterNativeRedirect
        {
            Slot = uint.CreateChecked(slot),
            Hint = expected with { Term = leader.Term },
            Address = address.AbsoluteUri,
        };
        var error = new BinaryCallError { Detail = ClusterNativeRedirect.Detail };
        error.Trailers.Add(new BinaryCallError.Types.Trailer { Key = ClusterNativeRedirect.Trailer, Binary = redirect.ToByteArray() });
        throw new ServerCallException(FrameStatus.FailedPrecondition, error);
    }

    private bool StillCurrent(CatalogCheckpoint view, int slot, CatalogGroupPlacement group,
        string cache, string key, ClusterDirectHint expected)
    {
        if (view.Ranges != null)
        {
            var next = _catalog();
            return NativeRangeAuthority.Matches(next, cache, key, expected) &&
                next?.Groups?.FindPlacement(group.Plan.GroupId) == group;
        }

        if (_catalog() is not { Slots: { } slots, Groups: { } groups } current)
            return false;

        var before = view.Slots!.Find(slot);
        var after = slots.Find(slot);
        return current.Revision == view.Revision ||
               (before.Epoch == after.Epoch && before.GroupId == after.GroupId && groups.FindPlacement(group.Plan.GroupId) == group &&
                CatalogTransferLedger.Find(current.Transfers, slot) == CatalogTransferLedger.Find(view.Transfers, slot));
    }
}
