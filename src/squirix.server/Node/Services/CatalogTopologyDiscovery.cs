using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Threading;
using Squirix.Transport.Wire;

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

    public bool UsesRangeMap => _catalog.Manifest.Version == GenesisManifest.RangeVersion;

    public void Dispose() => _gate.Dispose();

    public async Task<ClusterTopologyResponse?> ReadAsync(CancellationToken cancellationToken)
    {
        using var lease = await _gate.LockAsync(cancellationToken).ConfigureAwait(false);
        if (_catalog.Current is not { } view)
            return null;

        if (_cached != null && view.Revision == _revision && _clock.GetElapsedTime(_readAt) < RefreshWindow)
            return _cached;

        var topology = await ProjectAsync(view, ObserveAsync, cancellationToken).ConfigureAwait(false);
        if (topology == null || UsesRangeMap != (topology.Version == 2))
            return null;

        _revision = view.Revision;
        _readAt = _clock.GetTimestamp();
        _cached = topology;
        return topology;
    }

    internal static async Task<ClusterTopologyResponse?> ProjectAsync(CatalogCheckpoint view,
        Func<CatalogGroupPlacement, CancellationToken, Task<LeaderRoute?>> observe, CancellationToken cancellationToken)
    {
        if (view.Membership is not { } members || view.Groups is not { } groups ||
            (view.Ranges == null) == (view.Slots == null) || view.Ranges is { Revision: 0 })
            return null;

        var topology = new ClusterTopologyResponse
        {
            Version = view.Ranges == null ? 1U : 2U,
            ClusterId = view.ClusterId.ToString("N"),
            Revision = view.Revision,
        };
        foreach (var member in members.Admissions)
        {
            var node = member.Node;
            topology.Nodes.Add(new ClusterTopologyNode
            {
                NodeId = node.NodeId,
                Incarnation = view.Ranges == null ? string.Empty : node.Incarnation.ToString("N"),
                NativeAddress = node.NativeAddress.AbsoluteUri,
                RespAddress = node.RespAddress.AbsoluteUri,
                PeerAddress = node.PeerAddress.AbsoluteUri,
            });
        }

        if (view.Ranges is { } ranges)
            AddRanges(topology, ranges);
        else
        {
            foreach (var range in view.Slots!.Ranges)
            {
                topology.Ranges.Add(new ClusterTopologyRange
                {
                    FirstSlot = uint.CreateChecked(range.Start),
                    EndSlot = uint.CreateChecked(range.End),
                    GroupId = range.GroupId.ToString("N"),
                    Epoch = range.Epoch,
                });
            }
        }

        foreach (var placement in groups.Placements)
        {
            if (placement.Proof == null || RangeGroupLifecycle.IsRetired(view, placement.Plan.GroupId))
                continue;
            var leader = await observe(placement, cancellationToken).ConfigureAwait(false);
            topology.Groups.Add(DescribeGroup(placement, leader, topology.Version == 2));
        }

        return topology;
    }

    private static void AddRanges(ClusterTopologyResponse topology, RangeCatalogState ranges)
    {
        topology.MapRevision = ranges.Revision;
        foreach (var route in ranges.Routes)
        {
            topology.Ranges.Add(new ClusterTopologyRange
            {
                RangeId = route.Id.ToString("N"),
                Start = Boundary(route.Start, false),
                End = Boundary(route.End, route.End == RangeBoundaryCodec.EndOfSpace),
                GroupId = route.Owner.ToString("N"),
                Epoch = route.Epoch,
            });
        }

        foreach (var id in ranges.Metadata.Retired)
            topology.Retired.Add(id.ToString("N"));

        // The hash is only a routing hint. A collision requires an exact tuple check on the server.
        foreach (var prefix in ranges.Metadata.Overlays)
        {
            topology.Overlays.Add(new ClusterTopologyOverlay
            {
                Parent = prefix.Parent.ToString("N"),
                Target = prefix.Target.ToString("N"),
                Attempt = prefix.Attempt.ToString("N"),
                ThroughHash = RangePartitioner.Hash(prefix.Key),
            });
        }

        static byte[] Boundary(UInt128 value, bool final)
        {
            var bytes = new byte[final ? RangeBoundaryCodec.EndSize : RangeBoundaryCodec.FiniteSize];
            if (!RangeBoundaryCodec.TryWrite(bytes, value, final, out var written) || written != bytes.Length)
                throw new InvalidDataException("Invalid range boundary in catalog discovery.");
            return bytes;
        }
    }

    private Task<LeaderRoute?> ObserveAsync(CatalogGroupPlacement placement, CancellationToken token) =>
        _leaders.TryGetLeader(placement.StorageId, out var route) && placement.EffectiveVoters.AsSpan().Contains(route.NodeId)
            ? Task.FromResult<LeaderRoute?>(route)
            : _observer.ObserveLeaderAsync(placement, token);

    private static ClusterTopologyGroup DescribeGroup(CatalogGroupPlacement placement, LeaderRoute? leader, bool range)
    {
        var voters = placement.EffectiveVoters;
        var promotion = placement.EffectivePromotion;
        if (leader is { } hint && (!voters.AsSpan().Contains(hint.NodeId) ||
            hint.Term < (promotion?.ConfigurationTerm ?? placement.Proof!.Term)))
            leader = null;
        var group = new ClusterTopologyGroup
        {
            GroupId = placement.StorageId,
            Configuration = range ? promotion?.ConfigurationIndex ?? placement.Proof!.ConfigurationIndex : 0,
            LeaderNodeId = leader?.NodeId ?? string.Empty,
            LeaderTerm = leader?.Term ?? 0,
        };
        foreach (var voter in voters)
            group.Voters.Add(new ClusterTopologyVoter { NodeId = voter });

        return group;
    }
}
