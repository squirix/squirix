using System;
using System.IO;
using System.Threading.Tasks;
using Squirix.Server.Clustering;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Networking.Scurry;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.TestKit;
using Squirix.Testing;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Checks range observation exchange.</summary>
public sealed class RangeObservationExchangeTests
{
    private static readonly Guid Group = Id(4);
    private static readonly RangeRoute Route = new(Id(5), 0, RangeBoundaryCodec.EndOfSpace, Group, 1);
    private static readonly CatalogCheckpoint State = Create();
    private static readonly RangeObservationScope Scope = new(State.ClusterId, State.Revision, State.Ranges!.Revision, Id(2), 7, Id(1), Id(9));

    /// <summary>Checks that rebases elapsed times across clocks including the round trip.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task ClockRebaseIncludesRoundTrip()
    {
        var source = new FakeTimeProvider(DateTimeOffset.UnixEpoch.AddYears(70));
        var receiver = new FakeTimeProvider(DateTimeOffset.UnixEpoch.AddYears(10));
        var sample = Sample(source);
        source.Advance(TimeSpan.FromSeconds(3));
        var request = new RangeObservationFrame { Scope = Scope };
        var decoded = RangeObservationFrame.Parser.ParseFrom(request.ToByteArray());
        _ = await Assert.That(decoded.Payload.IsEmpty).IsTrue();
        _ = await Assert.That(decoded.Scope).IsEqualTo(Scope);
        _ = await Assert.That(PeerProtocol.Route(PeerOperation.RangeObservation).Path).IsEqualTo(PeerProtocol.Prefix + "replication/RangeObservation");
        var sent = receiver.GetTimestamp();
        var response = new RangeObservationFrame { Scope = decoded.Scope, Payload = RangeObservationCodec.Pack(sample, source) };
        var wire = RangeObservationFrame.Parser.ParseFrom(response.ToByteArray());
        receiver.Advance(TimeSpan.FromSeconds(2));
        var restored = RangeObservationCodec.Unpack(wire, "a", receiver, sent);
        _ = await Assert.That(receiver.GetElapsedTime(restored.Demand.Ended, receiver.GetTimestamp())).IsEqualTo(TimeSpan.FromSeconds(5));
        _ = await Assert.That(receiver.GetElapsedTime(restored.Demand.Started, restored.Demand.Ended)).IsEqualTo(TimeSpan.FromSeconds(10));
        _ = await Assert.That(receiver.GetElapsedTime(restored.Storage![0].Started, receiver.GetTimestamp())).IsEqualTo(TimeSpan.FromSeconds(9));
        _ = await Assert.That(restored.Storage[0].MembershipChanges).IsEqualTo(2L);
        _ = await Assert.That(restored.Resources.Groups[0]).IsEqualTo(sample.Resources.Groups[0]);
        _ = await Assert.That(restored.Demand.Rows[0].Keys[0]).IsEqualTo(sample.Demand.Rows[0].Keys[0]);
        _ = await Assert.That(restored.Demand.Rows[0].Bins[0]).IsEqualTo(sample.Demand.Rows[0].Bins[0]);
        _ = await Assert.That(restored.Demand.Rows[0].P99Ticks).IsEqualTo(sample.Demand.Rows[0].P99Ticks);
        _ = await Assert.That(restored.Demand.Rows[0].ServiceTicks).IsEqualTo(sample.Demand.Rows[0].ServiceTicks);
        _ = await Assert.That(Valid(restored, receiver)).IsTrue();
        receiver.Advance(TimeSpan.FromSeconds(12));
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(
            (wire, receiver, sent),
            static input => RangeObservationCodec.Unpack(input.wire, "a", input.receiver, input.sent));
        receiver.Advance(TimeSpan.FromSeconds(4));
        _ = await Assert.That(Valid(restored, receiver)).IsFalse();
    }

    /// <summary>Checks that partial ownership leaves both groups unknown and retains other follower measurements.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task PartialOwnersKeepOtherFollowerSamples()
    {
        var clock = new FakeTimeProvider();
        var sample = Sample(clock);
        var target = Id(11);
        var independent = Id(12);
        var cut = RangePartitioner.Hash("cursor");
        var (state, overlay) = PartialState(cut, target, independent);
        var ranges = state.Ranges!;
        var targetRoute = ranges.Routes[1];
        var stable = ranges.Routes[2];
        var meter = new RangeTelemetry(clock);
        _ = meter.Rotate(sample.Demand.Policy, ranges);
        meter.Transfer(Group, Route.Id, 9);
        meter.Transfer(target, Route.Id, 12);
        meter.Applied(target, Route.Id, 19, false, null);
        meter.Client(target, Route.Id, cut, true, 120, (10, 2), RangeClientOutcome.Success);
        clock.Advance(TimeSpan.FromSeconds(10));
        var window = meter.Rotate(sample.Demand.Policy, ranges);
        var storage = new RangeStorageEstimate(independent, stable.Id, 1, 20, 0) { Started = clock.GetTimestamp() };
        var a = sample with
        {
            Demand = window,
            Resources = sample.Resources with { Groups = [sample.Resources.Groups[0], Idle(target), Idle(independent)] },
            Storage = [storage],
        };
        var b = a with { Node = "b", Demand = window with { Rows = [] } };
        var c = a with { Node = "c" };
        _ = await Assert.That(RangeObservationSet.Valid(state, [a, b, c], clock)).IsTrue();
        _ = await Assert.That(b.TryStorage(Group, null, clock, out _)).IsFalse();
        _ = await Assert.That(window.Complete).IsTrue();
        _ = await Assert.That(Array.Find(window.Rows, row => row.Group == target)!.Completed).IsEqualTo(1L);
        var conflict = ranges with { Metadata = ranges.Metadata with { Overlays = [overlay, overlay with { Target = independent }] } };
        _ = await Assert.That(RangeObservationSet.Valid(state with { Ranges = conflict }, [a, b, c], clock)).IsFalse();
        _ = await Assert.That(b.TryStorage(target, null, clock, out _)).IsFalse();
        _ = await Assert.That(b.TryStorage(independent, null, clock, out var estimate)).IsTrue();
        _ = await Assert.That(estimate.Entries).IsEqualTo(1L);
        _ = await Assert.That(RangeObservationSet.Valid(state, [a, b with { Storage = [] }, c], clock)).IsFalse();
        foreach (var route in new[] { Route, targetRoute })
        {
            var invented = new RangeStorageEstimate(route.Owner, route.Id, 0, 0, 0) { Started = clock.GetTimestamp() };
            _ = await Assert.That(RangeObservationSet.Valid(state, [a, b with { Storage = [storage, invented] }, c], clock)).IsFalse();
        }

        var foreign = window.Rows[0] with { Group = independent };
        _ = await Assert.That(RangeObservationSet.Valid(state, [a, b with { Demand = window with { Rows = [foreign] } }, c], clock)).IsFalse();
        return;

        static RangeGroupResources Idle(Guid id)
        {
            return new RangeGroupResources(id, "a", 7, 0, 0, 0, 0, 0, true) { TransferBytes = 0 };
        }
    }

    /// <summary>Distinguishes a leader's replication estimate from the followers' local backlogs.</summary>
    [Test]
    public async Task ProjectsRemoteGroupProgress()
    {
        var clock = new FakeTimeProvider();
        var a = Sample(clock);
        var leader = a.Resources.Groups[0] with { LagEntries = 17 };
        var follower = leader with { LagEntries = 4 };
        var b = a with { Node = "b", Resources = a.Resources with { Groups = [follower] } };
        var c = a with { Node = "c" };
        a = a with { Resources = a.Resources with { Groups = [leader] } };
        RangeObservation[] windows = [c, a, b];
        _ = await Assert.That(RangeObservationSet.Valid(State, windows, clock)).IsTrue();
        var observed = clock.GetUtcNow();
        clock.Advance(TimeSpan.FromSeconds(1));
        var samples = new ClusterObservations(windows, clock);
        var remote = new ReplicaGroup { GroupId = Group, VoterIds = ["a", "b", "c"] };
        var member = new Member { NodeId = "b" };
        var view = new ClusterReadView(ReadStatus.Success, State) { Groups = [remote], Members = [member] };
        samples.Apply(view, "d");
        _ = await Assert.That(member.LastObservedAtUtc).IsEqualTo(observed);
        _ = await Assert.That(samples.LastObserved("d")).IsNull();
        var group = remote.Observation!;
        _ = await Assert.That(group.ObservedAtUtc).IsEqualTo(observed);
        _ = await Assert.That(group.LeaderId).IsEqualTo("a");
        _ = await Assert.That(group.Term).IsEqualTo(7UL);
        _ = await Assert.That(group.MaxLagEntries).IsEqualTo(17L);
        _ = await Assert.That(group.FollowerBacklog.Count).IsEqualTo(2);
        _ = await Assert.That(group.FollowerBacklog["b"]).IsEqualTo(4L);
        _ = await Assert.That(group.FollowerBacklog["c"]).IsEqualTo(0L);
        samples.Apply(view, "b");
        _ = await Assert.That(remote.Observation).IsNull();
    }

    /// <summary>Old terms, stale windows and conflicting local evidence cannot describe current leadership.</summary>
    [Test]
    public async Task DiscardsStaleObservations()
    {
        var clock = new FakeTimeProvider();
        var a = Sample(clock);
        RangeObservation[] windows = [a, a with { Node = "b" }, a with { Node = "c" }];
        var samples = new ClusterObservations(windows, clock);
        var newer = new ReplicaGroup { GroupId = Group, LocalReplica = new ReplicaObservation { CurrentTerm = 8 } };
        var conflict = new ReplicaGroup { GroupId = Group, LocalReplica = new ReplicaObservation { CurrentTerm = 7, LeaderHintId = "b" } };
        var view = new ClusterReadView(ReadStatus.Success, State) { Groups = [newer, conflict] };
        samples.Apply(view, "b");
        _ = await Assert.That(newer.Observation).IsNull();
        _ = await Assert.That(conflict.Observation).IsNull();
        var report = new RangeAdaptivePlanner(clock).Observe(State, 3, windows) with { OldestSample = RangePlacementFence.OldestSample(windows) };
        _ = await Assert.That(report.IsCurrent(State.Revision, 3, clock)).IsTrue();
        _ = await Assert.That(report.IsCurrent(State.Revision + 1, 3, clock)).IsFalse();
        _ = await Assert.That(report.IsCurrent(State.Revision, 4, clock)).IsFalse();
        clock.Advance(RangeSamplingPolicy.MaximumAge + TimeSpan.FromSeconds(1));
        _ = await Assert.That(report.IsCurrent(State.Revision, 3, clock)).IsFalse();
    }

    /// <summary>A missed collection must not erase a fresh observation or provide a placement decision.</summary>
    [Test]
    public async Task MissedCollectionPreservesFreshTelemetry()
    {
        var clock = new FakeTimeProvider();
        var planner = new RangeAdaptivePlanner(clock);
        var a = Sample(clock);
        RangeObservation[] windows = [a, a with { Node = "b" }, a with { Node = "c" }];
        _ = await Assert.That(RangeObservationSet.Valid(State, windows, clock)).IsTrue();
        var observed = clock.GetUtcNow();
        var valid = planner.ObservePeriodic(State, 3, windows, null);
        _ = await Assert.That(valid.CurrentObservations(State.Revision, 3, clock)?.LastObserved("a")).IsEqualTo(observed);

        clock.Advance(RangeSamplingPolicy.Duration);
        var latest = planner.ObservePeriodic(State, 3, null, valid);
        _ = await Assert.That(latest.IsCurrent(State.Revision, 3, clock)).IsFalse();
        _ = await Assert.That(RangePlacementWorker.Proposal(State, 3, latest)).IsNull();
        _ = await Assert.That(latest.CurrentObservations(State.Revision, 3, clock)?.LastObserved("a")).IsEqualTo(observed);
        _ = await Assert.That(latest.CurrentObservations(State.Revision + 1, 3, clock)).IsNull();
        _ = await Assert.That(latest.CurrentObservations(State.Revision, 4, clock)).IsNull();
        _ = await Assert.That(planner.ObservePeriodic(State, 4, null, latest).CurrentObservations(State.Revision, 4, clock)).IsNull();
        var changed = State with { Revision = State.Revision + 1 };
        _ = await Assert.That(planner.ObservePeriodic(changed, 3, null, latest).CurrentObservations(changed.Revision, 3, clock)).IsNull();
        clock.Advance(RangeSamplingPolicy.Duration + TimeSpan.FromTicks(1));
        _ = await Assert.That(latest.CurrentObservations(State.Revision, 3, clock)).IsNull();
    }

    /// <summary>Checks that rejects incomplete hosts divergent leaders and invented demand.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task RejectIncompleteOrDivergentHostData()
    {
        var clock = new FakeTimeProvider();
        var a = Sample(clock);
        var b = a with { Node = "b" };
        var c = a with { Node = "c" };
        _ = await Assert.That(RangeObservationSet.Valid(State, [c, a, b], clock)).IsTrue();
        _ = await Assert.That(RangeObservationSet.Valid(State, [a, b], clock)).IsFalse();
        _ = await Assert.That(RangeObservationSet.Valid(State, [a, b, b], clock)).IsFalse();
        var otherTerm = c.Resources.Groups[0] with { Term = 8 };
        var diverged = c with { Resources = c.Resources with { Groups = [otherTerm] } };
        _ = await Assert.That(RangeObservationSet.Valid(State, [a, b, diverged], clock)).IsFalse();
        var inconsistent = c with { Resources = c.Resources with { NetworkBytes = 0 } };
        _ = await Assert.That(RangeObservationSet.Valid(State, [a, b, inconsistent], clock)).IsFalse();
        _ = await Assert.That(RangeObservationSet.Valid(State, [a, b, c with { Storage = [] }], clock)).IsFalse();
        var row = a.Demand.Rows[0];
        _ = await Assert.That(RangeObservationSet.ValidDemand(row with { Histogram = [] }, in Route)).IsFalse();
        _ = await Assert.That(RangeObservationSet.ValidDemand(row with { Bins = [] }, in Route)).IsFalse();
        _ = await Assert.That(RangeObservationSet.ValidDemand(row with { Keys = [new RangeDemandKey(4, 1, 1)] }, in Route)).IsFalse();
    }

    /// <summary>Checks that rejects wrong incarnations or stale coordinator even when terms agree.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task RejectStaleCoordinatorOrIncarnation()
    {
        _ = await Assert.That(RangeObservationExchange.Matches(State, "a", "b", in Scope)).IsTrue();
        _ = await Assert.That(RangeObservationExchange.Matches(State, "a", "c", in Scope)).IsFalse();
        _ = await Assert.That(RangeObservationExchange.Matches(State, "a", "b", Scope with { Host = Id(50) })).IsFalse();
        _ = await Assert.That(RangeObservationExchange.Matches(State, "a", "b", Scope with { MapRevision = 1 })).IsFalse();
        _ = await Assert.That(RangeObservationExchange.Matches(State, "a", "b", Scope with { Revision = 1 })).IsFalse();
        var leader = new GroupLeaderView(true, true, false, 7, 7, default);
        var follower = new GroupLeaderView(true, false, false, 7, 7, new LeaderRoute("b", 7));
        _ = await Assert.That(RangeObservationExchange.MatchesLeader(in leader, "b", "b", 7, true)).IsTrue();
        _ = await Assert.That(RangeObservationExchange.MatchesLeader(in leader, "b", "b", 7, false)).IsFalse();
        _ = await Assert.That(RangeObservationExchange.MatchesLeader(leader with { HighestObservedTerm = 8 }, "b", "b", 7, true)).IsFalse();
        _ = await Assert.That(RangeObservationExchange.MatchesLeader(in follower, "a", "b", 7, true)).IsTrue();
        _ = await Assert.That(RangeObservationExchange.MatchesLeader(in follower, "a", "c", 7, true)).IsFalse();
        _ = await Assert.That(RangeObservationExchange.MatchesLeader(in follower, "a", "b", 6, true)).IsFalse();
    }

    private static CatalogCheckpoint Create()
    {
        var manifest = new GenesisManifest(GenesisManifest.CurrentVersion, Id(6), [Node("a", 1), Node("b", 2), Node("c", 3)]);
        var membership = new CatalogMembership(manifest.ClusterId, 1, CatalogMembership.Bootstrap(manifest, 1).Admissions, true);
        var plan = new CatalogGroupPlan(Id(8), Group, "a", ["a", "b", "c"]);
        var placement = new CatalogGroupPlacement(plan, 2, new CatalogGroupProof(Group, plan.OperationId, 2, 2, 1), 3);
        var metadata = new RangeCatalogMetadata(new RangeCatalogPolicy(1, 1, true, false, 4000, 8000, 1), [], [], [])
        {
            Budget = new RangePlacementBudget(1, 3, 256, 3, 2, [Host("a", 1), Host("b", 2), Host("c", 3)]),
        };
        return new CatalogCheckpoint(manifest.ClusterId, 9, membership)
        {
            Groups = new CatalogGroupDirectory([placement], membership, 9),
            Ranges = new RangeCatalogState(8, [Route], metadata),
        };

        static CatalogNodeIdentity Node(string name, int id)
        {
            return new CatalogNodeIdentity(
                name,
                Id(id),
                new Uri($"https://{name}.example:5100"),
                new Uri($"https://{name}.example:6100"),
                new Uri($"rediss://{name}.example:7100"));
        }

        static RangePlacementBudgetHost Host(string name, int id)
        {
            return new RangePlacementBudgetHost(
                name,
                Id(id),
                name,
                name,
                true,
                64,
                32,
                new RangePlacementResources(100, 100, 100, 100, 100),
                default,
                new RangePlacementResources(1, 1, 1, 1, 1));
        }
    }

    private static Guid Id(int value) => new(value, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);

    private static (CatalogCheckpoint State, RangeCatalogOverlay Overlay) PartialState(ulong cut, Guid target, Guid independent)
    {
        var targetRoute = new RangeRoute(Id(13), cut + 1, (UInt128)cut + 2, target, 1);
        var stable = new RangeRoute(Id(14), cut + 2, Route.End, independent, 1);
        var overlay = new RangeCatalogOverlay(Route.Id, Route.Epoch, Group, target, Id(15), Id(16), 1, 1, 8, 2, 3, 4, new string('a', 64), "cache", "cursor");
        var ranges = State.Ranges! with
        {
            Routes = [Route with { End = (UInt128)cut + 1 }, targetRoute, stable],
            Metadata = State.Ranges.Metadata with { Overlays = [overlay, overlay with { Attempt = Id(22), Decision = 9 }] },
        };
        var state = State with
        {
            Ranges = ranges,
            Groups = new CatalogGroupDirectory([.. State.Groups!.Placements, Placement(target, 4), Placement(independent, 6)], State.Membership!, State.Revision),
        };
        return (state, overlay);

        static CatalogGroupPlacement Placement(Guid owner, ulong revision)
        {
            var plan = new CatalogGroupPlan(Id(int.CreateChecked(revision) + 100), owner, "a", ["a", "b", "c"]);
            return new CatalogGroupPlacement(plan, revision, new CatalogGroupProof(owner, plan.OperationId, 2, 2, 1), revision + 1);
        }
    }

    private static RangeObservation Sample(FakeTimeProvider clock)
    {
        var telemetry = new RangeTelemetry(clock);
        var policy = RangeSamplingPolicy.From(State.Ranges!.Metadata.Policy);
        _ = telemetry.Rotate(policy, State.Ranges);
        telemetry.Client(Group, Route.Id, 4, true, 120, (10, 2), RangeClientOutcome.Success);
        clock.Advance(TimeSpan.FromSeconds(10));
        var demand = telemetry.Rotate(policy, State.Ranges);
        var replica = new RangeGroupResources(Group, "a", 7, 0, 0, 3, 110, 90, true) { TransferBytes = 10 };
        var host = new RangeHostResources(TimeSpan.FromSeconds(10).Ticks, 300, 1000, 800, 115, 91, 3, [replica], true)
        {
            TransferBytes = 10,
            CatalogNetworkBytes = 5,
            CatalogDiskBytes = 1,
            CatalogFlushTicks = 1,
        };
        return new RangeObservation("a", State.ClusterId, State.Revision, State.Ranges.Revision, demand, host)
        {
            Storage = [new RangeStorageEstimate(Group, Route.Id, 1, 42, 37) { Started = clock.GetTimestamp() - TimeSpan.FromSeconds(4).Ticks, MembershipChanges = 2 }],
        };
    }

    private static bool Valid(RangeObservation sample, TimeProvider clock) =>
        RangeObservationSet.Valid(State, [sample, sample with { Node = "b" }, sample with { Node = "c" }], clock);
}
