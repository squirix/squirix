using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Threading;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Primitives;

namespace Squirix.Server.Node.Services;

/// <summary>Publishes one committed map with admitted endpoints and independently observed Raft terms.</summary>
internal sealed class CatalogTopologyDiscovery : IClusterTopologyDiscovery, IDisposable
{
    private static readonly TimeSpan RefreshWindow = TimeSpan.FromMilliseconds(200);
    private readonly CatalogHostState _catalog;
    private readonly TimeProvider _clock;
    private readonly AsyncLock _gate = new();
    private readonly IGroupLeaderTable _leaders;
    private readonly Func<CatalogGroupPlacement, CancellationToken, Task<LeaderRoute?>> _observe;
    private readonly CatalogLearnerProofObserver _observer;
    private ClusterTopologyResponse? _cached;
    private long _readAt;
    private ulong _revision;

    internal CatalogTopologyDiscovery(CatalogHostState catalog, IGroupLeaderTable leaders, CatalogLearnerProofObserver observer, TimeProvider clock)
    {
        _catalog = catalog;
        _leaders = leaders;
        _observer = observer;
        _observe = ObserveAsync;
        _clock = clock;
    }

    public void Dispose() => _gate.Dispose();

    public async Task<ClusterTopologyResponse?> ReadAsync(CancellationToken cancellationToken)
    {
        using var lease = await _gate.LockAsync(cancellationToken).ConfigureAwait(false);
        if (_catalog.Manifest.Version != GenesisManifest.RangeVersion || _catalog.Serving is not { } view)
            return null;

        if (_cached != null && view.Revision == _revision && _clock.GetElapsedTime(_readAt) < RefreshWindow)
            return _cached;

        var topology = await ProjectAsync(view, _observe, cancellationToken).ConfigureAwait(false);
        if (topology == null)
            return null;

        _revision = view.Revision;
        _readAt = _clock.GetTimestamp();
        _cached = topology;
        return topology;
    }

    internal static async Task<ClusterTopologyResponse?> ProjectAsync(
        CatalogCheckpoint view,
        Func<CatalogGroupPlacement, CancellationToken, Task<LeaderRoute?>> observe,
        CancellationToken cancellationToken)
    {
        if (view.Membership is not { } members || view.Groups is not { } groups || view.Ranges is not { Revision: > 0 } ranges)
            return null;

        var topology = new ClusterTopologyResponse
        {
            Version = 2,
            ClusterId = view.ClusterId.ToString("N"),
            Revision = view.Revision,
        };
        foreach (var member in members.Admissions)
        {
            var node = member.Node;
            if (members.IsRetired(node.NodeId))
                continue;

            topology.Nodes.Add(
                new ClusterTopologyNode
                {
                    NodeId = node.NodeId,
                    Incarnation = node.Incarnation.ToString("N"),
                    NativeAddress = node.NativeAddress.AbsoluteUri,
                    RespAddress = node.RespAddress.AbsoluteUri,
                    PeerAddress = node.PeerAddress.AbsoluteUri,
                });
        }

        AddRanges(topology, ranges);

        foreach (var placement in groups.Placements)
        {
            if (placement.Proof == null || RangeGroupLifecycle.IsRetired(view, placement.Plan.GroupId))
                continue;
            var leader = await observe(placement, cancellationToken).ConfigureAwait(false);
            topology.Groups.Add(DescribeGroup(placement, leader));
        }

        return topology;
    }

    private static void AddRanges(ClusterTopologyResponse topology, RangeCatalogState ranges)
    {
        topology.MapRevision = ranges.Revision;
        foreach (var route in ranges.Routes)
        {
            topology.Ranges.Add(
                new ClusterTopologyRange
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
            topology.Overlays.Add(
                new ClusterTopologyOverlay
                {
                    Parent = prefix.Parent.ToString("N"),
                    Target = prefix.Target.ToString("N"),
                    Attempt = prefix.Attempt.ToString("N"),
                    ThroughHash = RangePartitioner.Hash(prefix.Key),
                });
        }

        return;

        static byte[] Boundary(UInt128 value, bool final)
        {
            var bytes = GC.AllocateArray<byte>(final ? RangeBoundaryCodec.EndSize : RangeBoundaryCodec.FiniteSize);
            return !RangeBoundaryCodec.TryWrite(bytes, value, final, out var written) || written != bytes.Length
                ? throw new InvalidDataException("Invalid range boundary in catalog discovery.")
                : bytes;
        }
    }

    private static ClusterTopologyGroup DescribeGroup(CatalogGroupPlacement placement, LeaderRoute? leader)
    {
        var voters = placement.EffectiveVoters;
        var promotion = placement.EffectivePromotion;
        if (leader is { } hint && (!voters.AsSpan().Contains(hint.NodeId) || hint.Term < (promotion?.ConfigurationTerm ?? placement.Proof!.Term)))
            leader = null;
        var group = new ClusterTopologyGroup
        {
            GroupId = placement.StorageId,
            Configuration = promotion?.ConfigurationIndex ?? placement.Proof!.ConfigurationIndex,
            LeaderNodeId = leader?.NodeId ?? string.Empty,
            LeaderTerm = leader?.Term ?? 0,
        };
        foreach (var voter in voters)
            group.Voters.Add(new ClusterTopologyVoter { NodeId = voter });

        return group;
    }

    private Task<LeaderRoute?> ObserveAsync(CatalogGroupPlacement placement, CancellationToken token) =>
        _leaders.TryGetLeader(placement.StorageId, out var route) && placement.EffectiveVoters.AsSpan().Contains(route.NodeId)
            ? Task.FromResult<LeaderRoute?>(route)
            : _observer.ObserveLeaderAsync(placement, token);
}
