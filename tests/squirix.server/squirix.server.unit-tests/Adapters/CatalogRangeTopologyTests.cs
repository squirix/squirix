using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Adapters.Requests;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Node.Backpressure;
using Squirix.Server.Node.Observability;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.UnitTests.Support;
using Squirix.Server.Utils;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using TUnit.Mocks;

namespace Squirix.Server.UnitTests.Adapters;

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
    public async Task DiscoveryPreservesPublishedPrefixes(CancellationToken token)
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
        Publish(ref state, first, 100);
        Publish(ref state, second, 110);
        var topology = await ProjectAsync(state, 4, token);
        var bytes = topology.ToByteArray();
        _ = await Assert.That(bytes.AsSpan().IndexOf("private-"u8)).IsEqualTo(-1);
        _ = await Assert.That(bytes.AsSpan().IndexOf("abc"u8)).IsEqualTo(-1);
        var wire = ClusterTopologyResponse.Parser.ParseFrom(bytes);
        _ = await Assert.That(wire.Version).IsEqualTo(2U);
        _ = await Assert.That(wire.Revision).IsEqualTo(state.Revision);
        _ = await Assert.That(wire.MapRevision).IsEqualTo(6UL);
        await AssertOverlaysAsync(wire);

        _ = await Assert.That(wire.Overlays[0].Attempt).IsEqualTo(first.Attempt.ToString("N"));
        _ = await Assert.That(wire.Overlays[1].Attempt).IsEqualTo(second.Attempt.ToString("N"));
        _ = await Assert.That(wire.Ranges.Count).IsEqualTo(2);
        CheckBounds(wire.Ranges[0], in Parent, false);
        CheckBounds(wire.Ranges[1], in Other, true);
        _ = await Assert.That(wire.Nodes[0].Incarnation).IsEqualTo(Id('a').ToString("N"));
        _ = await Assert.That(wire.Groups[0].Configuration).IsEqualTo(1UL);
        _ = await Assert.That(wire.Groups[0].LeaderTerm).IsEqualTo(4UL);
        var newer = await ProjectAsync(state, 5, token);
        _ = await Assert.That(newer.MapRevision).IsEqualTo(wire.MapRevision);
        _ = await Assert.That(newer.Revision).IsEqualTo(wire.Revision);
        _ = await Assert.That(newer.Groups[0].LeaderTerm).IsEqualTo(5UL);
        _ = await Assert.That(newer.Groups[1].LeaderTerm).IsEqualTo(wire.Groups[1].LeaderTerm);

        var final = second with
        {
            Attempt = Id(15),
            After = second.Through,
            Through = null,
            Successors = [first.Successors[0] with { Id = Id(16) }],
        };
        Publish(ref state, final, 120);
        var finished = await ProjectAsync(state, 5, token);
        var complete = ClusterTopologyResponse.Parser.ParseFrom(finished.ToByteArray());
        _ = await Assert.That(complete.Overlays.Count).IsEqualTo(0);
        _ = await Assert.That(complete.MapRevision).IsEqualTo(state.Ranges!.Revision);
        _ = await Assert.That(complete.Retired.Count).IsEqualTo(1);
        _ = await Assert.That(complete.Retired[0]).IsEqualTo(Parent.Id.ToString("N"));
        CheckBounds(complete.Ranges[0], final.Successors[0], false);
    }

    /// <summary>Discovery refuses preview requests and never downgrades range clients to a slot map.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task DispatchNegotiatesOnlySupportedViews(CancellationToken token)
    {
        using var root = new TempDirectory("range-discovery");
        await using var journal = await StallableJournal.CreateAsync(root, false, token);
        var harness = new FusedWriteHarness(root, journal);
        var gate = IBackpressureGate.Mock(MockBehavior.Strict);
        var admission = new CacheRequestAdmission(gate.Object, SharedClientIdResolver.Instance);
        var correlation = new ServerCallCorrelation(NullLogger<ServerCallCorrelation>.Instance, "node-a");
        var ranges = await ProjectAsync(Create(), 4, token);
        var preview = new ClusterTopologyResponse { Version = 1 };
        _ = await Assert.That((await DiscoverAsync(ranges, 2)).Payload).IsEqualTo(ranges);
        _ = await Assert.That((await DiscoverAsync(preview, 2)).Status).IsEqualTo(FrameStatus.FailedPrecondition);
        _ = await Assert.That((await DiscoverAsync(preview, 1)).Status).IsEqualTo(FrameStatus.FailedPrecondition);
        _ = await Assert.That((await DiscoverAsync(ranges, 1)).Status).IsEqualTo(FrameStatus.FailedPrecondition);
        _ = await Assert.That((await DiscoverAsync(ranges, 3)).Status).IsEqualTo(FrameStatus.FailedPrecondition);
        return;

        ValueTask<BinaryResponse> DiscoverAsync(ClusterTopologyResponse topology, uint version)
        {
            var dispatcher = new CacheRequestDispatcher(harness.Adapter, admission, correlation, topology: new Discovery(topology));
            var request = new ClusterTopologyRequest { Version = version };
            var call = new CacheRequestContext { Path = "/ClusterTopology", RequestAborted = token };
            var context = new CacheRequestDispatcher.Request(call, null, Task.CompletedTask);
            return dispatcher.ExecuteAsync(BinaryOperation.ClusterTopology, request.ToByteArray(), in context);
        }
    }

    private static void Apply(ref CatalogCheckpoint state, RangeCatalogCommand command)
    {
        var next = RangeDecisionLedger.Apply(state, command, state.Revision + 1, 1);
        if (next.Revision != state.Revision + 1)
            throw new InvalidDataException($"Catalog declined {command.Action}.");
        state = next;
    }

    private static async Task AssertOverlaysAsync(ClusterTopologyResponse wire)
    {
        _ = await Assert.That(wire.Overlays.Count).IsEqualTo(2);
        foreach (var overlay in wire.Overlays)
        {
            _ = await Assert.That(overlay.Parent).IsEqualTo(Parent.Id.ToString("N"));
            _ = await Assert.That(overlay.Target).IsEqualTo(Target.ToString("N"));
            _ = await Assert.That(overlay.ThroughHash).IsEqualTo(RangePartitioner.Hash("abc"));
        }
    }

    private static void CheckBounds(ClusterTopologyRange item, in RangeRoute expected, bool final)
    {
        if (item.FirstSlot != 0 || item.EndSlot != 0 || item.Epoch != expected.Epoch || !string.Equals(item.RangeId, expected.Id.ToString("N"), StringComparison.Ordinal) ||
            !string.Equals(item.GroupId, expected.Owner.ToString("N"), StringComparison.Ordinal) || !RangeBoundaryCodec.TryRead(item.Start.Span, false, out var start) ||
            start != expected.Start || !RangeBoundaryCodec.TryRead(item.End.Span, final, out var end) || end != expected.End)
            throw new InvalidDataException("Mismatched wire range.");
    }

    private static CatalogCheckpoint Create()
    {
        var manifest = new GenesisManifest(GenesisManifest.RangeVersion, Id(1), [Node("a"), Node("b"), Node("c")])
        {
            InitialGroups = 2,
            PlacementBudget = new RangePlacementBudget(1, 3, 256, 3, 2, [Host(Node("a")), Host(Node("b")), Host(Node("c"))]),
        };

        var membership = new CatalogMembership(manifest.ClusterId, 1, CatalogMembership.Bootstrap(manifest, 1).Admissions, true);
        var metadata = new RangeCatalogMetadata(new RangeCatalogPolicy(1, 1, true, false, 4000, 8000, 1), [], [], []);
        return new CatalogCheckpoint(manifest.ClusterId, 6, membership)
        {
            Groups = new CatalogGroupDirectory([Placement(Source, 2), Placement(Target, 4)], membership, 6),
            Ranges = new RangeCatalogState(6, [Parent, Other], metadata),
        };

        static RangePlacementBudgetHost Host(CatalogNodeIdentity node)
        {
            return new RangePlacementBudgetHost(
                node.NodeId,
                node.Incarnation,
                node.NodeId,
                node.NodeId,
                true,
                64,
                32,
                new RangePlacementResources(100, 100, 100, 100, 100),
                default,
                new RangePlacementResources(1, 1, 1, 1, 1));
        }
    }

    private static Guid Id(int value) => new(value, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);

    private static CatalogNodeIdentity Node(string name) => new(
        name,
        Id(name[0]),
        new Uri($"https://{name}.example:5100"),
        new Uri($"https://{name}.example:6100"),
        new Uri($"rediss://{name}.example:7100"));

    private static CatalogGroupPlacement Placement(Guid group, ulong revision)
    {
        var plan = new CatalogGroupPlan(Id(30 + int.CreateChecked(revision)), group, "a", ["a", "b", "c"]);
        return new CatalogGroupPlacement(plan, revision, new CatalogGroupProof(group, plan.OperationId, 2, 2, 1), revision + 1);
    }

    private static async Task<ClusterTopologyResponse> ProjectAsync(CatalogCheckpoint state, ulong term, CancellationToken token)
    {
        var response = await CatalogTopologyDiscovery.ProjectAsync(
            state,
            (placement, _) => Task.FromResult<LeaderRoute?>(placement.Plan.GroupId == Source ? new LeaderRoute("a", term) : new LeaderRoute("b", 7)),
            token);
        return response ?? ThrowHelper.Throw<ClusterTopologyResponse>(new InvalidDataException("Expected a serving range topology."));
    }

    private static void Publish(ref CatalogCheckpoint state, RangeChange change, ulong index)
    {
        Apply(ref state, new RangeCatalogCommand(RangeCatalogAction.Reserve, state.Revision, change));
        Apply(
            ref state,
            new RangeCatalogCommand(RangeCatalogAction.Commit, state.Revision, change, new HandoffLogPosition(index, 4), new HandoffLogPosition(index, 5), new string('a', 64)));
        var decision = state.Revision;
        Apply(ref state, new RangeCatalogCommand(RangeCatalogAction.Publish, state.Revision, change, Decision: decision, Applied: new HandoffLogPosition(index + 1, 5)));
        Apply(ref state, new RangeCatalogCommand(RangeCatalogAction.Release, state.Revision, change, Decision: decision, Cleanup: new HandoffLogPosition(index + 2, 4)));
    }

    private sealed class Discovery : IClusterTopologyDiscovery
    {
        private readonly ClusterTopologyResponse _response;

        internal Discovery(ClusterTopologyResponse response)
        {
            _response = response;
        }

        public Task<ClusterTopologyResponse?> ReadAsync(CancellationToken cancellationToken) => Task.FromResult<ClusterTopologyResponse?>(_response);
    }
}
