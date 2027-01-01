using System;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Node.Services;
using Squirix.Testing;
using Squirix.Transport.Wire;

namespace Squirix.Server.UnitTests.Node.Services;

internal static class RangePlannerTrace
{
    internal static readonly Guid Group = Id(2);
    internal static readonly Guid Range = Id(3);
    internal static readonly Guid Neighbor = Id(6);

    internal static Guid Id(int value) => new(value, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);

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
                spare ? [new CatalogAdmission(a, Guid.Empty, 1), new CatalogAdmission(b, Guid.Empty, 1), new CatalogAdmission(c, Guid.Empty, 1), new CatalogAdmission(d, Id(14), 4)] : [new CatalogAdmission(a, Guid.Empty, 1), new CatalogAdmission(b, Guid.Empty, 1), new CatalogAdmission(c, Guid.Empty, 1)],
                true);
            var plan = new CatalogGroupPlan(Id(4), Group, "a", ["a", "b", "c"]);
            var placement = new CatalogGroupPlacement(plan, 2, new CatalogGroupProof(Group, plan.OperationId, 2, 2, 1), 3);
            var policy = new RangeCatalogPolicy(1, 1, observeOnly, false, 4000, 8000, 1)
            {
                Execution = new RangePlacementExecution(leader, false, false, false, false),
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
                    coldPair ? [new RangeRoute(Range, 0, midpoint, Group, 1), new RangeRoute(Neighbor, midpoint, RangeBoundaryCodec.EndOfSpace, Group, 1)] : [new RangeRoute(Range, 0, RangeBoundaryCodec.EndOfSpace, Group, 1)],
                    metadata),
            };
            State.Validate();
            _planner = new RangeAdaptivePlanner(Clock);
        }

        internal FakeTimeProvider Clock { get; } = new();

        internal CatalogCheckpoint State { get; set; }

        internal void AddFifthHost()
        {
            var initial = State;
            var extra = Node("e", 15);
            var membership = new CatalogMembership(initial.ClusterId, 5, initial.Membership!.Admissions.Add(new CatalogAdmission(extra, Guid.NewGuid(), 5)), true);
            var ranges = initial.Ranges!;
            var budget = ranges.Metadata.Budget!;
            var metadata = ranges.Metadata with { Budget = budget with { Hosts = budget.Hosts.Add(Host(extra)) }, Transfers = [] };
            State = initial with { Membership = membership, Revision = 5, Ranges = ranges with { Metadata = metadata } };
        }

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
                        Bins = [new RangeLoadBin(42, 42, 0, 100, 6L << 20, 63000)],
                    };
                    demand = demand with { Rows = [writes] };
                }

                windows[i] = sample with
                {
                    Resources = host,
                    Demand = demand,
                    Storage = [new RangeStorageEstimate(Group, Range, 100, (12 + delta) << 20, 0) { Started = demand.Started }],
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
                        Bins = [new RangeLoadBin(42, 42, 100, 0, NetworkCapacity, (NetworkCapacity + 99) / 100)],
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
                        ? [new RangeStorageEstimate(Group, Range, 1, 512, 0) { Started = start }, new RangeStorageEstimate(Group, Neighbor, 1, 512, 0) { Started = start }]
                        : [new RangeStorageEstimate(Group, Range, 1, 1024, 0) { Started = start }],
                };
            }
        }

        internal RangePlacementIntent? Observe(RangeObservation[] windows, ulong term = 2) => Report(windows, term).Choice;

        internal RangeAdaptivePlanner.Report Report(RangeObservation[] windows, ulong term = 2) => _planner.Observe(State, term, windows);

        private static RangePlacementBudgetHost Host(CatalogNodeIdentity node) => new(
            node.NodeId,
            node.Incarnation,
            node.NodeId,
            node.NodeId,
            true,
            32,
            16,
            new RangePlacementResources(1L << 30, 2L << 30, TimeSpan.TicksPerSecond, NetworkCapacity, 10000),
            default,
            new RangePlacementResources(1024, 1024, 1000, 1024, 10));

        private static RangeDemand HotKey()
        {
            var histogram = new long[256];
            histogram[80] = 100;
            return new RangeDemand(Group, Range, 100, 0, 102400, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, histogram, [new RangeDemandKey(42, 100, 0)])
            {
                ServiceTicks = 5 * TimeSpan.TicksPerSecond,
                Bins = [new RangeLoadBin(42, 42, 100, 0, 102400, 1024)],
            };
        }

        private static CatalogNodeIdentity Node(string name, int id) => new(
            name,
            Id(id),
            new Uri($"https://{name}.example:5100"),
            new Uri($"https://{name}.example:6100"),
            new Uri($"rediss://{name}.example:7100"));
    }
}
