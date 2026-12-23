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

    /// <summary>Checks that administrative snapshot binds cluster revision and one policy class.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task SnapshotBindsRevisionAndPolicy()
    {
        var state = new Trace().State;
        var edit = new SquirixPlacementPolicy(state, "Unknown") { ObserveOnly = false, Leader = true };
        _ = await Assert.That(state.Ranges!.Metadata.Policy.ObserveOnly).IsTrue();
        _ = await Assert.That(edit.Update(state with { ClusterId = Guid.NewGuid() })).IsNull();
        edit.Concurrency = 0;
        _ = await Assert.That(edit.Update(state)).IsNull();
        edit.Concurrency = 1;
        var next = RangeDecisionLedger.Apply(state, edit.Update(state)!, 6, 3);
        _ = await Assert.That(edit.Update(next)).IsNull();
        var effective = new SquirixPlacementPolicy(next, "Unknown");
        _ = await Assert.That(effective.PolicyRevision).IsEqualTo(6UL);
        _ = await Assert.That(effective.CatalogRevision).IsEqualTo(6UL);
        _ = await Assert.That(effective.ObserveOnly).IsFalse();
        foreach (var kind in Enum.GetValues<RangePlacementKind>())
            _ = await Assert.That(next.Ranges!.Metadata.Policy.Execution.Allows(kind)).IsEqualTo(kind == RangePlacementKind.Leader);
    }

    /// <summary>Checks that pause wins over delayed plan and requires fresh evidence after resume.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task ResumeNeedsFreshEvidenceAfterPause()
    {
        var trace = new Trace(observeOnly: false, leader: true);
        var state = trace.State;
        var policy = state.Ranges!.Metadata.Policy;
        for (var i = 0; i < 2; i++)
            _ = await Assert.That(trace.Observe(trace.Next())).IsNull();
        var samples = trace.Next();
        var report = trace.Report(samples);
        var proposal = RangePlacementWorker.Proposal(state, 2, report);
        _ = await Assert.That(proposal?.Intent).IsNotNull();
        _ = await Assert.That(RangePlacementWorker.Proposal(state, 3, report)).IsNull();
        var accepted = proposal!.Intent!.Apply(state, 5);
        accepted.Validate();
        _ = await Assert.That(accepted.Ranges!.Metadata.Placement.Pending).IsEqualTo(proposal.Intent.Intent);

        var stop = new RangeCatalogCommand(RangeCatalogAction.Policy, state.Revision, Policy: policy with { Paused = true });
        var paused = RangeDecisionLedger.Apply(state, stop, 7, 2);
        _ = await Assert.That(paused.Ranges!.Metadata.Policy.Paused).IsTrue();
        _ = await Assert.That(paused.Ranges.Metadata.Policy.Revision).IsEqualTo(7UL);
        _ = await Assert.That(proposal.Intent.Apply(paused, 8).Ranges!.Metadata.Placement.Pending).IsNull();
        _ = await Assert.That(RangePlacementWorker.Proposal(paused, 2, report)).IsNull();
        var draining = RangeDecisionLedger.Apply(accepted, stop with { ExpectedRevision = 5 }, 7, 2);
        _ = await Assert.That(draining.Ranges!.Metadata.Placement.Pending).IsEqualTo(proposal.Intent.Intent);

        var resume = stop with { ExpectedRevision = 7, Policy = policy with { Revision = 7 } };
        var resumed = RangeDecisionLedger.Apply(paused, resume, 8, 3);
        _ = await Assert.That(resumed.Ranges!.Metadata.Policy.Paused).IsFalse();
        trace.State = resumed;
        for (var i = 0; i < 2; i++)
            _ = await Assert.That(trace.Observe(trace.Next(), 3)).IsNull();
        var fresh = trace.Report(trace.Next(), 3);
        _ = await Assert.That(RangePlacementWorker.Proposal(resumed, 3, fresh)?.Intent).IsNotNull();
        _ = await Assert.That(RangePlacementFence.Fresh(trace.Clock, RangePlacementFence.OldestSample(samples))).IsFalse();
    }

    /// <summary>Checks that rejects invalid and concurrent policy edits atomically.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task RejectConcurrentOrInvalidPolicyEdit()
    {
        var state = new Trace().State;
        var policy = state.Ranges!.Metadata.Policy;
        foreach (var invalid in new[]
        {
            policy with { Revision = 2 }, policy with { Version = 2 }, policy with { Low = 0 },
            policy with { High = policy.Low }, policy with { High = 10000 },
            policy with { Concurrency = 0 }, policy with { Concurrency = 5 },
        })
        {
            var edit = new RangeCatalogCommand(RangeCatalogAction.Policy, state.Revision, Policy: invalid with { Paused = true });
            _ = await Assert.That(ReferenceEquals(state, RangeDecisionLedger.Apply(state, edit, 5, 2))).IsTrue();
        }

        var first = new RangeCatalogCommand(RangeCatalogAction.Policy, state.Revision, Policy: policy with { Low = 2000 });
        var next = RangeDecisionLedger.Apply(state, first, 5, 2);
        var competing = first with { Policy = policy with { High = 9500 } };
        _ = await Assert.That(ReferenceEquals(next, RangeDecisionLedger.Apply(next, competing, 6, 2))).IsTrue();
        _ = await Assert.That(ReferenceEquals(next, RangeDecisionLedger.Apply(next, competing with { ExpectedRevision = 5 }, 6, 2))).IsTrue();
        _ = await Assert.That(next.Ranges!.Metadata.Policy).IsEqualTo(policy with { Low = 2000, Revision = 5 });
    }

    /// <summary>A new RF3 leader sends two copies instead of receiving one. Include client traffic on its new host.</summary>
    [Test]
    public async Task LeaderMoveCountsFanoutAndClients()
    {
        var trace = new Trace();
        for (var i = 0; i < 3; i++)
        {
            var report = trace.Report(trace.NetworkWindow(true));
            _ = await Assert.That(report.Status).IsEqualTo(RangePlacementHistory.Result.Accepted);
            _ = await Assert.That(report.Choice).IsNull();
        }

        // Removing only the catalog load leaves 60% fanout plus 10% client demand on the new leader.
        var choice = trace.Observe(trace.NetworkWindow(false));
        _ = await Assert.That(choice).IsNotNull();
        _ = await Assert.That(choice!.Kind).IsEqualTo(RangePlacementKind.Leader);
        _ = await Assert.That(choice.Target).IsEqualTo("b");
        _ = await Assert.That(choice.Before).IsEqualTo(9000);

        // At 2^24 B/s the two rates round up to 10066330 + 1677722 B/s, then to 7001 bp.
        _ = await Assert.That(choice.Settled).IsEqualTo(7001);
    }

    /// <summary>Outside observation mode a disabled leadership action must not win even if it would reduce CPU pressure.</summary>
    [Test]
    public async Task HonorsLeadershipOutsideObserveMode()
    {
        var disabled = new Trace(observeOnly: false);
        var enabled = new Trace(observeOnly: false, leader: true);
        for (var i = 0; i < 3; i++)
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
        for (var i = 1; i <= 3; i++)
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
            _ = await Assert.That(choice.LeaderTerm).IsEqualTo(7UL);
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
    public async Task ElectionAndStalenessRequireNewEvidence()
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
    public async Task IndivisibleHotKeyStaysWithoutRoom()
    {
        var trace = new Trace();
        for (var i = 0; i < 12; i++)
        {
            var windows = trace.Next(true);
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
    public async Task QuietPeriodAllowsLocalMerge()
    {
        var trace = new Trace(true);
        for (var i = 0; i < 11; i++)
            _ = await Assert.That(trace.Observe(trace.Next())).IsNull();
        var choice = trace.Observe(trace.Next());
        _ = await Assert.That(choice).IsNotNull();
        _ = await Assert.That(choice!.Kind).IsEqualTo(RangePlacementKind.Merge);
        _ = await Assert.That(choice.Range).IsEqualTo(Range);
        _ = await Assert.That(choice.Neighbor).IsEqualTo(Neighbor);
        _ = await Assert.That(choice.ReplicatedBytes).IsEqualTo(0L);
    }

    /// <summary>A learner absorbs future growth only. The removed copy and catch-up writes stay charged.</summary>
    [Test]
    public async Task OnlyFreeHostsProjectPostCatchUpGrowth()
    {
        var trace = new Trace(spare: true);
        _ = await Assert.That(trace.Observe(trace.MemoryWindow())).IsNull();
        _ = await Assert.That(trace.Observe(trace.MemoryWindow())).IsNull();
        var choice = trace.Observe(trace.MemoryWindow());
        _ = await Assert.That(choice).IsNotNull();
        _ = await Assert.That(choice!.Kind).IsEqualTo(RangePlacementKind.Replica);
        _ = await Assert.That(choice.SourceNode).IsEqualTo("b");
        _ = await Assert.That(choice.Target).IsEqualTo("d");
        _ = await Assert.That(choice.ReplicatedBytes).IsEqualTo(24L << 20);
        _ = await Assert.That(choice.Before).IsEqualTo(9083);
        _ = await Assert.That(choice.Peak).IsGreaterThan(choice.Before);

        // 672 MiB of measured RSS / (80% of 1 GiB), plus ongoing writes until promotion.
        _ = await Assert.That(choice.Settled).IsGreaterThan(8203);
        _ = await Assert.That(choice.Settled).IsLessThan(choice.Before - 500);
        _ = await Assert.That((choice with { Id = Id(22) }).HasShape()).IsTrue();
    }

    /// <summary>No spare voter, insufficient overlapping space or no proven growth means no memory relief.</summary>
    /// <param name="spare">Whether spare capacity is available.</param>
    /// <param name="tight">Whether to use a constrained budget.</param>
    /// <param name="growing">Whether demand increases.</param>
    [Test]
    [Arguments(false, false, true)]
    [Arguments(true, true, true)]
    [Arguments(true, false, false)]
    public async Task RejectsFutileMemoryMoves(bool spare, bool tight, bool growing)
    {
        var trace = new Trace(spare: spare);
        for (var i = 0; i < 4; i++)
        {
            var report = trace.Report(trace.MemoryWindow(tight, growing));
            _ = await Assert.That(report.Status).IsEqualTo(RangePlacementHistory.Result.Accepted);
            _ = await Assert.That(report.Choice).IsNull();
            if (i >= 2 && tight)
                _ = await Assert.That(report.Rejections.ContainsKey(RangePlacementScoring.Rejection.Peak)).IsTrue();
        }
    }

    /// <summary>A flat voter or catch-up beyond the horizon removes the apparent gain.</summary>
    /// <param name="slow">Whether to simulate a slow participant.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task RequiresCorroboratedGrowthBeyondCatchUp(bool slow)
    {
        var trace = new Trace(spare: true);
        for (var i = 0; i < 3; i++)
        {
            var windows = trace.MemoryWindow();
            var sample = windows[2];
            var storage = sample.Storage![0];
            windows[2] = sample with
            {
                Storage = [slow ? storage with { BackedBytes = 120L << 20 } : storage with { ResidentBytes = 12L << 20 }],
            };
            var report = trace.Report(windows);
            _ = await Assert.That(report.Status).IsEqualTo(RangePlacementHistory.Result.Accepted);
            _ = await Assert.That(report.Choice).IsNull();
            if (i == 2)
                _ = await Assert.That(report.Examined).IsGreaterThan(0);
        }
    }

    private static Guid Id(int value) => new(value, 0, 0, new byte[8]);

    internal sealed class Trace
    {
        private const long NetworkCapacity = 1L << 24;
        private readonly RangeAdaptivePlanner _planner;
        private long _sequence;

        internal Trace(bool coldPair = false, bool observeOnly = true, bool leader = false, bool spare = false)
        {
            var a = Node("a", 10);
            var b = Node("b", 11);
            var c = Node("c", 12);
            var d = Node("d", 13);
            var membership = new CatalogMembership(
                Id(1),
                spare ? 4UL : 1UL,
                spare ? [new(a, Guid.Empty, 1), new(b, Guid.Empty, 1), new(c, Guid.Empty, 1), new(d, Id(14), 4)] : [new(a, Guid.Empty, 1), new(b, Guid.Empty, 1), new(c, Guid.Empty, 1)],
                true);
            var plan = new CatalogGroupPlan(Id(4), Group, "a", ["a", "b", "c"]);
            var placement = new CatalogGroupPlacement(plan, 2, new CatalogGroupProof(Group, plan.OperationId, 2, 2, 1), 3);
            var policy = new RangeCatalogPolicy(1, 1, observeOnly, false, 4000, 8000, 1)
            {
                Execution = new(leader, false, false, false, false),
            };
            var metadata = new RangeCatalogMetadata(policy, [], [], [])
            {
                Budget = new RangePlacementBudget(1, 3, 32, 3, 2, spare ? [Host(a), Host(b), Host(c), Host(d)] : [Host(a), Host(b), Host(c)]),
            };
            const ulong midpoint = 1UL << 63;
            State = new CatalogCheckpoint(Id(1), 4, membership)
            {
                Groups = new CatalogGroupDirectory([placement], membership, 4),
                Ranges = new RangeCatalogState(
                    4,
                    coldPair ? [new(Range, 0, midpoint, Group, 1), new(Neighbor, midpoint, RangeBoundaryCodec.EndOfSpace, Group, 1)] : [new(Range, 0, RangeBoundaryCodec.EndOfSpace, Group, 1)],
                    metadata),
            };
            State.Validate();
            _planner = new RangeAdaptivePlanner(Clock);
        }

        internal FakeTimeProvider Clock { get; } = new();

        internal CatalogCheckpoint State { get; set; }

        internal RangePlacementIntent? Observe(RangeObservation[] windows, ulong term = 2) =>
            Report(windows, term).Choice;

        internal RangeAdaptivePlanner.Report Report(RangeObservation[] windows, ulong term = 2) =>
            _planner.Observe(State, term, windows);

        internal RangeObservation[] MemoryWindow(bool tight = false, bool growing = true)
        {
            var windows = Next();
            var delta = growing ? (_sequence - 1) * 6 : 0;
            for (var i = 0; i < windows.Length; i++)
            {
                var sample = windows[i];
                var host = sample.Resources with
                {
                    CpuTicks = TimeSpan.TicksPerSecond,
                    ResidentBytes = ((i == 1 ? 660 : 100) + delta) << 20,
                };
                var demand = sample.Demand;
                if (i == 0)
                {
                    var writes = demand.Rows[0] with
                    {
                        Reads = 0,
                        Writes = 100,
                        ClientBytes = 6L << 20,
                        ReplicaBytes = 6L << 20,
                        Bins = [new(42, 42, 0, 100, 6L << 20, 63000)],
                    };
                    demand = demand with { Rows = [writes] };
                }

                windows[i] = sample with
                {
                    Resources = host,
                    Demand = demand,
                    Storage = [new(Group, Range, 100, (12 + delta) << 20, 0) { Started = demand.Started }],
                };
            }

            if (State.Membership!.Contains("d"))
            {
                var learner = windows[2] with
                {
                    Node = "d",
                    Storage = [],
                    Resources = windows[2].Resources with { Groups = [], ResidentBytes = (tight ? 710L : 100L) << 20 },
                };
                return [.. windows, learner];
            }

            return windows;
        }

        internal RangeObservation[] NetworkWindow(bool catalogBusy)
        {
            var samples = Next();
            for (var i = 0; i < samples.Length; i++)
            {
                var sample = samples[i];

                // In a ten-second window, one second's capacity corresponds to 10% utilization.
                var fanout = i == 0 ? 6 * NetworkCapacity : 3 * NetworkCapacity;
                var catalog = catalogBusy && i != 0 ? 3 * NetworkCapacity : 0;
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
            var start = Clock.GetTimestamp();
            Clock.Advance(RangeSamplingPolicy.Duration);
            _sequence++;
            return [Sample("a"), Sample("b"), Sample("c")];

            RangeObservation Sample(string node)
            {
                var cold = State.Ranges!.Routes.Length == 2;
                var window = new RangeDemandWindow(
                    RangeSamplingPolicy.From(State.Ranges.Metadata.Policy),
                    _sequence,
                    start,
                    Clock.GetTimestamp(),
                    true,
                    !cold && string.Equals(node, "a", StringComparison.Ordinal) ? [HotKey()] : []);
                var cpu = (!cold && (string.Equals(node, "a", StringComparison.Ordinal) || saturated) ? 9L : 1L) * TimeSpan.TicksPerSecond;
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
            new(
                node.NodeId,
                node.Incarnation,
                node.NodeId,
                node.NodeId,
                true,
                32,
                16,
                new(1L << 30, 2L << 30, TimeSpan.TicksPerSecond, NetworkCapacity, 10000),
                default,
                new(1024, 1024, 1000, 1024, 10));

        private static CatalogNodeIdentity Node(string name, int id) =>
            new(name, Id(id), new Uri($"https://{name}.example:5100"), new Uri($"https://{name}.example:6100"), new Uri($"rediss://{name}.example:7100"));
    }
}
