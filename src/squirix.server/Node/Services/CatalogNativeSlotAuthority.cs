using System;
using System.Text;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Errors;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Runtime.Contracts;
using Squirix.Transport.Binary;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Cache;

namespace Squirix.Server.Node.Services;

/// <summary>Checks native direct calls against committed catalog coordinates and elected data group authority.</summary>
internal sealed class CatalogNativeSlotAuthority : IClusterDirectAuthority
{
    private readonly CatalogHostState _catalog;
    private readonly IGroupLeaderTable _leaders;

    internal CatalogNativeSlotAuthority(CatalogHostState catalog, IGroupLeaderTable leaders)
    {
        _catalog = catalog;
        _leaders = leaders;
    }

    public void EnsureLocal(string cache, string key, string routedGroup, in ClusterDirectHint hint)
    {
        var slot = RedisHashSlot.GetSlot(key);
        if (_catalog.Current is not { Slots: { } slots, Groups: { } groups, Membership: { } members } view)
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

        if (!_leaders.TryGetLeader(group.StorageId, out var leader) || leader.Term < 2 || !group.EffectiveVoters.AsSpan().Contains(leader.NodeId) ||
            members.FindNode(leader.NodeId)?.NativeAddress is not { } address)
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
}
