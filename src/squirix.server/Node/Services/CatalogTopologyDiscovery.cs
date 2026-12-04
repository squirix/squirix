using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Threading;
using Squirix.Transport.Wire.Cache;

namespace Squirix.Server.Node.Services;

/// <summary>Publishes one committed map with admitted endpoints and independently observed Raft terms.</summary>
internal sealed class CatalogTopologyDiscovery : IClusterTopologyDiscovery, IDisposable
{
    private static readonly TimeSpan RefreshWindow = TimeSpan.FromMilliseconds(200);
    private readonly AsyncLock _gate = new();
    private readonly CatalogHostState _catalog;
    private readonly IGroupLeaderTable _leaders;
    private readonly CatalogLearnerProofObserver _observer;
    private readonly TimeProvider _clock;
    private ClusterTopologyResponse? _cached;
    private ulong _revision;
    private long _readAt;

    internal CatalogTopologyDiscovery(CatalogHostState catalog, IGroupLeaderTable leaders, CatalogLearnerProofObserver observer, TimeProvider clock)
    {
        _catalog = catalog;
        _leaders = leaders;
        _observer = observer;
        _clock = clock;
    }

    public void Dispose() => _gate.Dispose();

    public async Task<ClusterTopologyResponse?> ReadAsync(CancellationToken cancellationToken)
    {
        using var lease = await _gate.LockAsync(cancellationToken).ConfigureAwait(false);
        if (_catalog.Current is not { Membership: { } members, Groups: { } groups, Slots: { } slots } view)
            return null;

        if (_cached != null && view.Revision == _revision && _clock.GetElapsedTime(_readAt) < RefreshWindow)
            return _cached;

        var topology = new ClusterTopologyResponse { Version = 1, ClusterId = view.ClusterId.ToString("N"), Revision = slots.Revision };
        foreach (var member in members.Admissions)
        {
            var node = member.Node;
            topology.Nodes.Add(new ClusterTopologyNode
            {
                NodeId = node.NodeId,
                NativeAddress = node.NativeAddress.AbsoluteUri,
                RespAddress = node.RespAddress.AbsoluteUri,
                PeerAddress = node.PeerAddress.AbsoluteUri,
            });
        }

        foreach (var range in slots.Ranges)
        {
            topology.Ranges.Add(new ClusterTopologyRange
            {
                FirstSlot = uint.CreateChecked(range.Start),
                EndSlot = uint.CreateChecked(range.End),
                GroupId = range.GroupId.ToString("N"),
                Epoch = range.Epoch,
            });
        }

        foreach (var placement in groups.Placements)
        {
            if (placement.Proof != null)
                topology.Groups.Add(await DescribeGroupAsync(placement, cancellationToken).ConfigureAwait(false));
        }

        _revision = view.Revision;
        _readAt = _clock.GetTimestamp();
        _cached = topology;
        return topology;
    }

    private async Task<ClusterTopologyGroup> DescribeGroupAsync(CatalogGroupPlacement placement, CancellationToken token)
    {
        var voters = placement.EffectiveVoters;
        var leader = _leaders.TryGetLeader(placement.StorageId, out var route) && voters.AsSpan().Contains(route.NodeId)
            ? route
            : await _observer.ObserveLeaderAsync(placement, token).ConfigureAwait(false);
        var group = new ClusterTopologyGroup
        {
            GroupId = placement.StorageId,
            LeaderNodeId = leader?.NodeId ?? string.Empty,
            LeaderTerm = leader?.Term ?? 0,
        };
        foreach (var voter in voters)
            group.Voters.Add(new ClusterTopologyVoter { NodeId = voter });

        return group;
    }
}
