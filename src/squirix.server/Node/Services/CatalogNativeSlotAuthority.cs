using System;
using System.Text;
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
        var slot = RedisHashSlot.GetSlot(key);
        if (_catalog() is not { Slots: { } slots, Groups: { } groups, Membership: { } members } view)
            throw new ServerCallException(FrameStatus.Unavailable, ClusterNativeRedirect.RouteUnavailable);

        var stable = slots.Find(slot);
        var transfer = CatalogTransferLedger.Find(view.Transfers, slot);
        var asking = transfer?.Cursor is { } cursor && cursor.IsAfter(HandoffBoundary.FromKey(cache, Encoding.UTF8.GetBytes(key)));
        var group = groups.FindPlacement(asking ? transfer!.Target : stable.GroupId)!;
        if (!string.Equals(routedGroup, group.StorageId, StringComparison.Ordinal) || hint.Epoch > stable.Epoch)
            throw ServerOpContract.SlotTransferInProgress();

        if (hint.Epoch == stable.Epoch && hint.Asking == asking && string.Equals(hint.GroupId, group.StorageId, StringComparison.Ordinal) &&
            _leaders.HasLocalAuthority(group.StorageId, out var term) && term == hint.Term)
            return;

        if (!_leaders.TryGetLeader(group.StorageId, out var leader) || leader.Term < 2 || !group.EffectiveVoters.AsSpan().Contains(leader.NodeId))
        {
            var observed = await _observeLeader(group, token).ConfigureAwait(false);
            token.ThrowIfCancellationRequested();
            if (observed is not { Term: >= 2 } remote || !group.EffectiveVoters.AsSpan().Contains(remote.NodeId) ||
                !StillCurrent(view, slot, group))
                throw new ServerCallException(FrameStatus.Unavailable, ClusterNativeRedirect.RouteUnavailable);

            leader = remote;
        }

        if (members.FindNode(leader.NodeId)?.NativeAddress is not { } address)
            throw new ServerCallException(FrameStatus.Unavailable, ClusterNativeRedirect.RouteUnavailable);

        if (string.Equals(hint.GroupId, group.StorageId, StringComparison.Ordinal) && hint.Term > leader.Term)
            throw new ServerCallException(FrameStatus.Unavailable, ClusterNativeRedirect.RouteUnavailable);

        var redirect = new ClusterNativeRedirect
        {
            Slot = uint.CreateChecked(slot),
            Hint = new ClusterDirectHint(group.StorageId, stable.Epoch, leader.Term, asking),
            Address = address.AbsoluteUri,
        };
        var error = new BinaryCallError { Detail = ClusterNativeRedirect.Detail };
        error.Trailers.Add(new BinaryCallError.Types.Trailer { Key = ClusterNativeRedirect.Trailer, Binary = redirect.ToByteArray() });
        throw new ServerCallException(FrameStatus.FailedPrecondition, error);
    }

    private bool StillCurrent(CatalogCheckpoint view, int slot, CatalogGroupPlacement group)
    {
        if (_catalog() is not { Slots: { } slots, Groups: { } groups } current)
            return false;

        var before = view.Slots!.Find(slot);
        var after = slots.Find(slot);
        return current.Revision == view.Revision ||
               (before.Epoch == after.Epoch && before.GroupId == after.GroupId && groups.FindPlacement(group.Plan.GroupId) == group &&
                CatalogTransferLedger.Find(current.Transfers, slot) == CatalogTransferLedger.Find(view.Transfers, slot));
    }
}
