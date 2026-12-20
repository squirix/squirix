using System;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Node.Services;
using Squirix.Testing;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Fixed RF3 traces cross catalog validation, observation admission, history and scoring.</summary>
public sealed class RangeAdaptivePlannerTests
{
    private static readonly Guid Group = Id(2);
    private static readonly Guid Range = Id(3);
    private static readonly Guid Neighbor = Id(6);

    /// <summary>A new RF3 leader sends two copies instead of receiving one. Include client traffic on its new host.</summary>
    [Test]
    public async Task CountsFanoutAndClientTrafficBeforeRelocatingLeadership()
    {
        var trace = new Trace();
        for (int i = 0; i < 3; i++)
        {
            var report = trace.Report(trace.NetworkWindow(catalogBusy: true));
            _ = await Assert.That(report.Status).IsEqualTo(RangePlacementHistory.Result.Accepted);
            _ = await Assert.That(report.Choice).IsNull();
        }

        // Removing only the catalog load leaves 60% fanout plus 10% client demand on the new leader.
        var choice = trace.Observe(trace.NetworkWindow(catalogBusy: false));
        _ = await Assert.That(choice).IsNotNull();
        _ = await Assert.That(choice!.Kind).IsEqualTo(RangePlacementKind.Leader);
        _ = await Assert.That(choice.Target).IsEqualTo("b");
        _ = await Assert.That(choice.Before).IsEqualTo(9000);
        // At 2^24 B/s the two rates round up to 10066330 + 1677722 B/s, then to 7001 bp.
        _ = await Assert.That(choice.Settled).IsEqualTo(7001);
    }

    /// <summary>Outside observation mode a disabled leadership action must not win even if it would reduce CPU pressure.</summary>
    [Test]
    public async Task HonorsLeadershipSwitchOutsideObservationMode()
    {
        var disabled = new Trace(observeOnly: false);
        var enabled = new Trace(observeOnly: false, leader: true);
        for (int i = 0; i < 3; i++)
        {
            _ = await Assert.That(disabled.Observe(disabled.Next())).IsNull();
            var choice = enabled.Observe(enabled.Next());
            if (i == 2)
                _ = await Assert.That(choice?.Kind).IsEqualTo(RangePlacementKind.Leader);
        }
    }

    /// <summary>A sustained CPU imbalance moves leadership in the forecast only. Equal voters tie by node ID.</summary>
    [Test]
    public async Task ReplaysSameChoiceAcrossObservationOrders()
    {
        var trace = new Trace();
        var reversed = new RangeAdaptivePlanner(trace.Clock);
        for (int i = 1; i <= 3; i++)
        {
            var windows = trace.Next();
            var choice = trace.Observe(windows);
            Array.Reverse(windows);
            var replay = reversed.Observe(trace.State, 2, windows).Choice;
            _ = await Assert.That(replay).IsEqualTo(choice);
            if (i < 3)
            {
                _ = await Assert.That(choice).IsNull();
                continue;
            }

            _ = await Assert.That(choice).IsNotNull();
            _ = await Assert.That(choice!.Kind).IsEqualTo(RangePlacementKind.Leader);
            _ = await Assert.That(choice.Group).IsEqualTo(Group);
            _ = await Assert.That(choice.SourceNode).IsEqualTo("a");
            _ = await Assert.That(choice.Target).IsEqualTo("b");
            _ = await Assert.That(choice.Before).IsEqualTo(9000);
            _ = await Assert.That(choice.Settled).IsEqualTo(5500);
            _ = await Assert.That(choice.ReplicatedBytes).IsEqualTo(0L);
            _ = await Assert.That(choice.Id).IsEqualTo(Guid.Empty);
            _ = await Assert.That((choice with { Id = Id(5) }).HasShape()).IsTrue();
        }

        _ = await Assert.That(trace.State.Ranges!.Metadata.Placement.Pending).IsNull();
    }

    /// <summary>The third cut is unusable once stale. A coordinator term change also starts a fresh streak.</summary>
    [Test]
    public async Task RequiresFreshEvidenceAfterStalenessAndElection()
    {
        var trace = new Trace();
        _ = await Assert.That(trace.Observe(trace.Next())).IsNull();
        _ = await Assert.That(trace.Observe(trace.Next())).IsNull();
        var stale = trace.Next();
        trace.Clock.Advance(RangeSamplingPolicy.MaximumAge + TimeSpan.FromSeconds(1));
        _ = await Assert.That(trace.Observe(stale)).IsNull();
        _ = await Assert.That(trace.Observe(trace.Next())).IsNull();
        _ = await Assert.That(trace.Observe(trace.Next())).IsNull();
        _ = await Assert.That(trace.Observe(trace.Next(), 3)).IsNull();
        _ = await Assert.That(trace.Observe(trace.Next(), 3)).IsNull();
        _ = await Assert.That(trace.Observe(trace.Next(), 3)?.Kind).IsEqualTo(RangePlacementKind.Leader);
    }

    /// <summary>A single hot key cannot be divided. Do not shift it onto equally busy hosts.</summary>
    [Test]
    public async Task IndivisibleHotKeyWithoutHeadroomDoesNotMove()
    {
        var trace = new Trace();
        for (int i = 0; i < 12; i++)
        {
            var windows = trace.Next(saturated: true);
            _ = await Assert.That(RangeObservationSet.Valid(trace.State, windows, trace.Clock)).IsTrue();
            var report = trace.Report(windows);
            _ = await Assert.That(report.Choice).IsNull();
            _ = await Assert.That(report.Status).IsEqualTo(RangePlacementHistory.Result.Accepted);
            _ = await Assert.That(report.Indivisible).IsEqualTo(i < 2 ? 0 : 1);
        }

        // The same indivisible demand can benefit from leadership relocation once capacity returns.
        _ = await Assert.That(trace.Observe(trace.Next())?.Kind).IsEqualTo(RangePlacementKind.Leader);
    }

    /// <summary>Cold neighbors need twelve complete windows before a consolidation recommendation.</summary>
    [Test]
    public async Task RecommendsSameOwnerMergeOnlyAfterLongQuietPeriod()
    {
        var trace = new Trace(coldPair: true);
        for (int i = 0; i < 11; i++)
            _ = await Assert.That(trace.Observe(trace.Next())).IsNull();
        var choice = trace.Observe(trace.Next());
        _ = await Assert.That(choice).IsNotNull();
        _ = await Assert.That(choice!.Kind).IsEqualTo(RangePlacementKind.Merge);
        _ = await Assert.That(choice.Range).IsEqualTo(Range);
        _ = await Assert.That(choice.Neighbor).IsEqualTo(Neighbor);
        _ = await Assert.That(choice.ReplicatedBytes).IsEqualTo(0L);
    }

    private static Guid Id(int value) => new(value, 0, 0, new byte[8]);

    private sealed class Trace
    {
        private const long NetworkCapacity = 1L << 24;
        private readonly RangeAdaptivePlanner _planner;
        private long _sequence;

        internal Trace(bool coldPair = false, bool observeOnly = true, bool leader = false)
        {
            var a = Node("a", 10);
            var b = Node("b", 11);
            var c = Node("c", 12);
            var membership = new CatalogMembership(Id(1), 1,
                [new(a, Guid.Empty, 1), new(b, Guid.Empty, 1), new(c, Guid.Empty, 1)], rangeFormat: true);
            var plan = new CatalogGroupPlan(Id(4), Group, "a", ["a", "b", "c"]);
            var placement = new CatalogGroupPlacement(plan, 2, new CatalogGroupProof(Group, plan.OperationId, 2, 2, 1), 3);
            var policy = new RangeCatalogPolicy(1, 1, observeOnly, false, 4000, 8000, 1)
            {
                Execution = new(leader, false, false, false, false),
            };
            var metadata = new RangeCatalogMetadata(policy, [], [], [])
            {
                Budget = new RangePlacementBudget(1, 3, 32, 3, 2, [Host(a), Host(b), Host(c)]),
            };
            const ulong Midpoint = 1UL << 63;
            State = new CatalogCheckpoint(Id(1), 4, null, membership)
            {
                Groups = new CatalogGroupDirectory([placement], membership, 4),
                Ranges = new RangeCatalogState(4, coldPair
                    ? [new(Range, 0, Midpoint, Group, 1), new(Neighbor, Midpoint, RangeBoundaryCodec.EndOfSpace, Group, 1)]
                    : [new(Range, 0, RangeBoundaryCodec.EndOfSpace, Group, 1)], metadata),
            };
            State.Validate();
            _planner = new RangeAdaptivePlanner(Clock);
        }

        internal FakeTimeProvider Clock { get; } = new();

        internal CatalogCheckpoint State { get; }

        internal RangePlacementIntent? Observe(RangeObservation[] windows, ulong term = 2) =>
            Report(windows, term).Choice;

        internal RangeAdaptivePlanner.Report Report(RangeObservation[] windows, ulong term = 2) =>
            _planner.Observe(State, term, windows);

        internal RangeObservation[] NetworkWindow(bool catalogBusy)
        {
            var samples = Next();
            for (int i = 0; i < samples.Length; i++)
            {
                var sample = samples[i];
                // In a ten-second window, one second's capacity corresponds to 10% utilization.
                long fanout = i == 0 ? 6 * NetworkCapacity : 3 * NetworkCapacity;
                long catalog = catalogBusy && i != 0 ? 3 * NetworkCapacity : 0;
                var replica = sample.Resources.Groups[0] with { NetworkBytes = fanout };
                var resources = sample.Resources with
                {
                    Groups = [replica],
                    NetworkBytes = fanout + catalog,
                    CatalogNetworkBytes = catalog,
                };
                var demand = sample.Demand;
                if (i == 0)
                {
                    var row = demand.Rows[0] with
                    {
                        ClientBytes = NetworkCapacity,
                        Bins = [new(42, 42, 100, 0, NetworkCapacity, (NetworkCapacity + 99) / 100)],
                    };
                    demand = demand with { Rows = [row] };
                }

                samples[i] = sample with { Resources = resources, Demand = demand };
            }

            return samples;
        }

        internal RangeObservation[] Next(bool saturated = false)
        {
            long start = Clock.GetTimestamp();
            Clock.Advance(RangeSamplingPolicy.Duration);
            _sequence++;
            return [Sample("a"), Sample("b"), Sample("c")];

            RangeObservation Sample(string node)
            {
                bool cold = State.Ranges!.Routes.Length == 2;
                var window = new RangeDemandWindow(RangeSamplingPolicy.From(State.Ranges.Metadata.Policy), _sequence,
                    start, Clock.GetTimestamp(), true, !cold && node == "a" ? [HotKey()] : []);
                long cpu = (!cold && (node == "a" || saturated) ? 9L : 1L) * TimeSpan.TicksPerSecond;
                var replica = new RangeGroupResources(Group, "a", 7, 0, 0, 0, 0, 0, true) { TransferBytes = 0 };
                var resources = new RangeHostResources(RangeSamplingPolicy.Duration.Ticks, cpu, 1024, 0, 0, 0, 0, [replica], true)
                {
                    TransferBytes = 0,
                    CatalogDiskBytes = 0,
                    CatalogFlushTicks = 0,
                    CatalogNetworkBytes = 0,
                };
                return new RangeObservation(node, State.ClusterId, State.Revision, State.Ranges.Revision, window, resources)
                {
                    Storage = cold
                        ? [new(Group, Range, 1, 512, 0) { Started = start }, new(Group, Neighbor, 1, 512, 0) { Started = start }]
                        : [new(Group, Range, 1, 1024, 0) { Started = start }],
                };
            }
        }

        private static RangeDemand HotKey()
        {
            var histogram = new long[256];
            histogram[80] = 100;
            return new RangeDemand(Group, Range, 100, 0, 102400, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, histogram, [new(42, 100, 0)])
            {
                ServiceTicks = 5 * TimeSpan.TicksPerSecond,
                Bins = [new(42, 42, 100, 0, 102400, 1024)],
            };
        }

        private static RangePlacementBudgetHost Host(CatalogNodeIdentity node) =>
            new(node.NodeId, node.Incarnation, node.NodeId, node.NodeId, true, 32, 16,
                new(1L << 30, 2L << 30, TimeSpan.TicksPerSecond, NetworkCapacity, 10000), default, new(1024, 1024, 1000, 1024, 10));

        private static CatalogNodeIdentity Node(string name, int id) =>
            new(name, Id(id), new Uri($"https://{name}.example:5100"), new Uri($"https://{name}.example:6100"), new Uri($"rediss://{name}.example:7100"));
    }
}
