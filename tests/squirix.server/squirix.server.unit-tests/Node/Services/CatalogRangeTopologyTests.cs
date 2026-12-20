using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Adapters.Requests;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Range discovery publishes one coherent catalog cut and independent, replaceable leader hints.</summary>
public sealed class CatalogRangeTopologyTests
{
    private static readonly Guid Source = Id(2);
    private static readonly Guid Target = Id(3);
    private static readonly RangeRoute Parent = new(Id(4), 0, 1UL << 63, Source, 1);
    private static readonly RangeRoute Other = new(Id(5), 1UL << 63, RangeBoundaryCodec.EndOfSpace, Target, 1);

    /// <summary>Two published batches can end at one hash. Neither namespace nor key belongs on the wire.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task DiscoveryPreservesDistinctPublishedPrefixes(CancellationToken token)
    {
        var state = Create();
        var cursor = HandoffBoundary.FromKey("private-first", "abc"u8);
        var first = new RangeChange(Id(10), Id(11), 1, 1, [Parent], [Parent with { Id = Id(12), Owner = Target, Epoch = 2 }])
        {
            Through = cursor,
        };
        var second = first with
        {
            Attempt = Id(13),
            Successors = [first.Successors[0] with { Id = Id(14) }],
            After = cursor,
            Through = HandoffBoundary.FromKey("private-second", "abc"u8),
        };
        Publish(first, 100);
        Publish(second, 110);
        var topology = await ProjectAsync(state, 4, token);
        var bytes = topology.ToByteArray();
        _ = await Assert.That(bytes.AsSpan().IndexOf("private-"u8)).IsEqualTo(-1);
        _ = await Assert.That(bytes.AsSpan().IndexOf("abc"u8)).IsEqualTo(-1);
        var wire = ClusterTopologyResponse.Parser.ParseFrom(bytes);
        _ = await Assert.That(wire.Version).IsEqualTo(2U);
        _ = await Assert.That(wire.Revision).IsEqualTo(state.Revision);
        _ = await Assert.That(wire.MapRevision).IsEqualTo(6UL);
        _ = await Assert.That(wire.Overlays.Count).IsEqualTo(2);
        foreach (var overlay in wire.Overlays)
        {
            _ = await Assert.That(overlay.Parent).IsEqualTo(Parent.Id.ToString("N"));
            _ = await Assert.That(overlay.Target).IsEqualTo(Target.ToString("N"));
            _ = await Assert.That(overlay.ThroughHash).IsEqualTo(RangePartitioner.Hash("abc"));
        }

        _ = await Assert.That(wire.Overlays[0].Attempt).IsEqualTo(first.Attempt.ToString("N"));
        _ = await Assert.That(wire.Overlays[1].Attempt).IsEqualTo(second.Attempt.ToString("N"));
        _ = await Assert.That(wire.Ranges.Count).IsEqualTo(2);
        CheckBounds(wire.Ranges[0], Parent, false);
        CheckBounds(wire.Ranges[1], Other, true);
        _ = await Assert.That(wire.Nodes[0].Incarnation).IsEqualTo(Id('a').ToString("N"));
        _ = await Assert.That(wire.Groups[0].Configuration).IsEqualTo(1UL);
        _ = await Assert.That(wire.Groups[0].LeaderTerm).IsEqualTo(4UL);
        var newer = await ProjectAsync(state, 5, token);
        _ = await Assert.That(newer.MapRevision).IsEqualTo(wire.MapRevision);
        _ = await Assert.That(newer.Revision).IsEqualTo(wire.Revision);
        _ = await Assert.That(newer.Groups[0].LeaderTerm).IsEqualTo(5UL);
        _ = await Assert.That(newer.Groups[1].LeaderTerm).IsEqualTo(wire.Groups[1].LeaderTerm);

        var final = second with { Attempt = Id(15), After = second.Through, Through = null,
            Successors = [first.Successors[0] with { Id = Id(16) }] };
        Publish(final, 120);
        var finished = await ProjectAsync(state, 5, token);
        var complete = ClusterTopologyResponse.Parser.ParseFrom(finished.ToByteArray());
        _ = await Assert.That(complete.Overlays.Count).IsEqualTo(0);
        _ = await Assert.That(complete.MapRevision).IsEqualTo(state.Ranges!.Revision);
        _ = await Assert.That(complete.Retired.Count).IsEqualTo(1);
        _ = await Assert.That(complete.Retired[0]).IsEqualTo(Parent.Id.ToString("N"));
        CheckBounds(complete.Ranges[0], final.Successors[0], false);

        void Publish(RangeChange change, ulong index)
        {
            Apply(new(RangeCatalogAction.Reserve, state.Revision, change));
            Apply(new(RangeCatalogAction.Commit, state.Revision, change, new(index, 4), new(index, 5), new string('a', 64)));
            var decision = state.Revision;
            Apply(new(RangeCatalogAction.Publish, state.Revision, change, Decision: decision, Applied: new(index + 1, 5)));
            Apply(new(RangeCatalogAction.Release, state.Revision, change, Decision: decision, Cleanup: new(index + 2, 4)));
        }

        void Apply(RangeCatalogCommand command)
        {
            var next = RangeDecisionLedger.Apply(state, command, state.Revision + 1, 1);
            if (next.Revision != state.Revision + 1)
                throw new InvalidDataException($"Catalog declined {command.Action}.");
            state = next;
        }
    }

    /// <summary>Version two requests can discover the internal preview. Version one cannot interpret ranges.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task DispatchNegotiatesOnlySupportedViews(CancellationToken token)
    {
        var ranges = await ProjectAsync(Create(), 4, token);
        var preview = new ClusterTopologyResponse { Version = 1 };
        _ = await Assert.That((await DiscoverAsync(ranges, 2)).Payload).IsEqualTo(ranges);
        _ = await Assert.That((await DiscoverAsync(preview, 2)).Payload).IsEqualTo(preview);
        _ = await Assert.That((await DiscoverAsync(preview, 1)).Payload).IsEqualTo(preview);
        _ = await Assert.That((await DiscoverAsync(ranges, 1)).Status).IsEqualTo(FrameStatus.FailedPrecondition);
        _ = await Assert.That((await DiscoverAsync(ranges, 3)).Status).IsEqualTo(FrameStatus.FailedPrecondition);

        ValueTask<BinaryResponse> DiscoverAsync(ClusterTopologyResponse topology, uint version)
        {
            var dispatcher = new CacheRequestDispatcher(null!, null!, null!, topology: new Discovery(topology));
            var request = new ClusterTopologyRequest { Version = version };
            var call = new CacheRequestContext { Path = "/ClusterTopology", RequestAborted = token };
            var context = new CacheRequestDispatcher.Request(call, null, Task.CompletedTask);
            return dispatcher.ExecuteAsync(BinaryOperation.ClusterTopology, request.ToByteArray(), in context);
        }
    }

    private static void CheckBounds(ClusterTopologyRange item, RangeRoute expected, bool final)
    {
        if (item.FirstSlot != 0 || item.EndSlot != 0 || item.Epoch != expected.Epoch ||
            item.RangeId != expected.Id.ToString("N") || item.GroupId != expected.Owner.ToString("N") ||
            !RangeBoundaryCodec.TryRead(item.Start.Span, false, out var start) || start != expected.Start ||
            !RangeBoundaryCodec.TryRead(item.End.Span, final, out var end) || end != expected.End)
            throw new InvalidDataException("Mismatched wire range.");
    }

    private static async Task<ClusterTopologyResponse> ProjectAsync(CatalogCheckpoint state, ulong term, CancellationToken token) =>
        await CatalogTopologyDiscovery.ProjectAsync(state, (placement, _) => Task.FromResult<LeaderRoute?>(
            placement.Plan.GroupId == Source ? new LeaderRoute("a", term) : new LeaderRoute("b", 7)), token) ??
            throw new InvalidDataException("Expected a serving range topology.");

    private static CatalogCheckpoint Create()
    {
        var manifest = new GenesisManifest(GenesisManifest.RangeVersion, Id(1), [Node("a"), Node("b"), Node("c")])
        {
            InitialGroups = 2,
            PlacementBudget = new(1, 3, 256, 3, 2, [Host(Node("a")), Host(Node("b")), Host(Node("c"))]),
        };

        static RangePlacementBudgetHost Host(CatalogNodeIdentity node) =>
            new(node.NodeId, node.Incarnation, node.NodeId, node.NodeId, true, 64, 32,
                new(100, 100, 100, 100, 100), default, new(1, 1, 1, 1, 1));

        var membership = new CatalogMembership(manifest.ClusterId, 1, CatalogMembership.Bootstrap(manifest, 1).Admissions, rangeFormat: true);
        var metadata = new RangeCatalogMetadata(new RangeCatalogPolicy(1, 1, true, false, 4000, 8000, 1), [], [], []);
        return new CatalogCheckpoint(manifest.ClusterId, 6, null, membership)
        {
            Groups = new CatalogGroupDirectory([Placement(Source, 2), Placement(Target, 4)], membership, 6),
            Ranges = new RangeCatalogState(6, [Parent, Other], metadata),
        };
    }

    private static CatalogGroupPlacement Placement(Guid group, ulong revision)
    {
        var plan = new CatalogGroupPlan(Id(30 + (int)revision), group, "a", ["a", "b", "c"]);
        return new CatalogGroupPlacement(plan, revision, new CatalogGroupProof(group, plan.OperationId, 2, 2, 1), revision + 1);
    }

    private static CatalogNodeIdentity Node(string name) =>
        new(name, Id(name[0]), new Uri($"https://{name}.example:5100"), new Uri($"https://{name}.example:6100"), new Uri($"rediss://{name}.example:7100"));

    private static Guid Id(int value) => new(value, 0, 0, new byte[8]);

    private sealed class Discovery : IClusterTopologyDiscovery
    {
        private readonly ClusterTopologyResponse _response;

        internal Discovery(ClusterTopologyResponse response) => _response = response;

        public bool UsesRangeMap => _response.Version == 2;

        public Task<ClusterTopologyResponse?> ReadAsync(CancellationToken cancellationToken) => Task.FromResult<ClusterTopologyResponse?>(_response);
    }
}
