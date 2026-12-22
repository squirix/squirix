using System;
using System.Collections.Immutable;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Node.Services;
using Squirix.Testing;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.Node.Services.RangeBatchScheduler;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Permits for concurrent steps are independent of Raft authority.</summary>
public sealed class RangeBatchSchedulerTests
{
    /// <summary>A local pause retains one recovery turn without admitting a new reservation.</summary>
    [Test]
    public async Task ZeroConcurrencyDrainsFrozenWorkOnly()
    {
        var state = Catalog();
        var first = Candidate(state, 0, 1);
        var second = Candidate(state, 3, 4);
        var pending = Reserve(Reserve(state, first), second);
        var clock = new FakeTimeProvider();
        var scheduler = new RangeBatchScheduler(clock, 0);
        clock.Advance(TimeSpan.FromSeconds(5));
        scheduler.Observe(true, HandoffPressure.None);
        _ = await Assert.That(scheduler.CanStart).IsFalse();
        _ = await Assert.That(scheduler.TryAcquire(state, [first], "a", out _)).IsFalse();
        using var drain = Take(scheduler, pending, first with { Phase = Phase.Frozen });
        _ = await Assert.That(drain.AllowPrecopy).IsFalse();
        _ = await Assert.That(scheduler.TryAcquire(pending, [second with { Phase = Phase.Frozen }], "a", out _)).IsFalse();
    }

    /// <summary>Admission stops immediately while the first bounded frozen turn still has dedicated capacity.</summary>
    [Test]
    public async Task EveryPressureSignalLimitsNewAndInflightWork()
    {
        var state = Catalog();
        var first = Candidate(state, 0, 1);
        var second = Candidate(state, 3, 4);
        var pending = Reserve(Reserve(state, first), second);
        var clock = new FakeTimeProvider();
        foreach (var signal in Enum.GetValues<HandoffPressure>())
        {
            if (signal == HandoffPressure.None)
                continue;

            var scheduler = new RangeBatchScheduler(clock, 4);
            for (int i = 0; i < 3; i++)
            {
                clock.Advance(TimeSpan.FromSeconds(1));
                scheduler.Observe(true, HandoffPressure.None);
            }

            scheduler.Observe(true, signal);
            _ = await Assert.That(scheduler.TryAcquire(state, [first], "a", out _)).IsFalse();
            using (var drain = Take(scheduler, pending, first with { Phase = Phase.Frozen }))
            {
                _ = await Assert.That(drain.ReadAhead).IsEqualTo(1);
                _ = await Assert.That(drain.AllowPrecopy).IsFalse();
                _ = await Assert.That(scheduler.TryAcquire(pending, [second with { Phase = Phase.Frozen }], "a", out _)).IsFalse();
            }

            using var next = Take(scheduler, pending, second with { Phase = Phase.Frozen });
            _ = await Assert.That(next.Work.Identity).IsEqualTo(second.Identity);
        }
    }

    /// <summary>Reaching the foreground budget stops planning and elective snapshots without blocking restore or voter repair.</summary>
    [Test]
    public async Task RecoveryKeepsIndependentCapacityAtSaturation()
    {
        var pressure = HandoffPressure.None;
        var host = new RangeHostWork(() => pressure);
        using var first = host.TryStage();
        using var second = host.TryStage();
        _ = await Assert.That(first).IsNotNull();
        _ = await Assert.That(second).IsNotNull();
        pressure = HandoffPressure.Foreground | HandoffPressure.Memory | HandoffPressure.Cpu | HandoffPressure.Storage;
        _ = await Assert.That(host.TryPlan()).IsNull();
        _ = await Assert.That(host.TrySnapshot(required: false)).IsNull();
        _ = await Assert.That(host.TryStage()).IsNull();
        first!.Dispose();
        _ = await Assert.That(host.TryStage()).IsNull();
        second!.Dispose();
        using var stage = host.TryStage();
        using var learner = host.TryCatchUp(learner: true);
        using var voter = host.TryCatchUp(learner: false);
        using var capture = host.TrySnapshot(required: true);
        using var restore = host.Rebuild.TryEnter();
        _ = await Assert.That(stage).IsNotNull();
        _ = await Assert.That(learner).IsNotNull();
        _ = await Assert.That(voter).IsNotNull();
        _ = await Assert.That(capture).IsNotNull();
        _ = await Assert.That(restore).IsNotNull();
        _ = await Assert.That(host.TryCatchUp(learner: false)).IsNull();
        _ = await Assert.That(host.TrySnapshot(required: true)).IsNull();
        pressure = HandoffPressure.None;
        using var plan = host.TryPlan();
        _ = await Assert.That(plan).IsNotNull();
    }

    /// <summary>AR34: every shared voter stores both the source spool and target stage until cleanup.</summary>
    [Test]
    public async Task ReservesBothCopiesUntilCleanupAcrossTenures()
    {
        var state = Catalog();
        var ranges = state.Ranges!;
        var budget = ranges.Metadata.Budget!;
        var host = budget.Hosts[1] with { Reserved = new(0, 71, 0, 0, 0) };
        budget = budget with { Hosts = budget.Hosts.SetItem(1, host) };
        state = state with { Ranges = ranges with { Metadata = ranges.Metadata with { Budget = budget } } };
        var first = Candidate(state, 0, 1);
        var reverse = Candidate(state, 1, 0);
        var clock = new FakeTimeProvider(DateTimeOffset.UnixEpoch);
        var scheduler = new RangeBatchScheduler(clock, 4);
        for (int i = 0; i < 3; i++)
        {
            clock.Advance(TimeSpan.FromSeconds(1));
            scheduler.Observe(true, HandoffPressure.None);
        }

        using (Take(scheduler, state, first))
        {
            _ = await Assert.That(scheduler.TryAcquire(state, [reverse], "a", out _)).IsFalse();
            using var independent = Take(scheduler, state, Candidate(state, 3, 4));
        }

        var pending = Reserve(state, first);
        _ = await Assert.That(pending.Revision).IsEqualTo(state.Revision + 1);
        _ = await Assert.That(Reserve(pending, reverse).Revision).IsEqualTo(pending.Revision);
        var other = Candidate(pending, 3, 4);
        using (var lease = Take(scheduler, pending, reverse, other))
            _ = await Assert.That(lease.Work).IsEqualTo(other);
        var parallel = Reserve(pending, other);
        _ = await Assert.That(parallel.Revision).IsEqualTo(pending.Revision + 1);
        _ = await Assert.That(parallel.Ranges!.Metadata.Decisions.Length).IsEqualTo(2);
        _ = await Assert.That(Reserve(parallel, reverse).Revision).IsEqualTo(parallel.Revision);
        var change = pending.Ranges!.Metadata.Decisions[0].Change;
        var aborted = RangeDecisionLedger.Apply(pending, new(RangeCatalogAction.Abort, pending.Revision, change), pending.Revision + 1, 3);
        _ = await Assert.That(aborted.Ranges!.Metadata.Decisions[0].Aborted).IsTrue();
        _ = await Assert.That(Reserve(aborted, reverse).Revision).IsEqualTo(aborted.Revision);
        var successor = new RangeBatchScheduler(TimeProvider.System);
        using (Take(successor, aborted, first with { Phase = Phase.Decided }))
            _ = await Assert.That(budget.FitsExisting(aborted)).IsTrue();

        var cleaned = RangeDecisionLedger.Apply(aborted,
            new(RangeCatalogAction.Release, aborted.Revision, change, Decision: aborted.Revision, Cleanup: new(4, 2)), aborted.Revision + 1, 3);
        _ = await Assert.That(Reserve(cleaned, reverse).Revision).IsEqualTo(cleaned.Revision + 1);
    }

    /// <summary>AR34: peer rebuild remains available under speculative and outbound snapshot pressure.</summary>
    [Test]
    public async Task SnapshotAndRepairReservationsAreIndependent()
    {
        var host = new RangeHostWork();
        using var snapshot = host.Snapshot.TryEnter() ?? throw new InvalidOperationException();
        _ = await Assert.That(host.Snapshot.TryEnter()).IsNull();
        using var first = host.Precopy.TryEnter();
        using var second = host.Precopy.TryEnter();
        using var third = host.Precopy.TryEnter();
        using var fourth = host.Precopy.TryEnter();
        _ = await Assert.That(host.Precopy.TryEnter()).IsNull();
        using var mandatory = host.Export.TryEnter();
        _ = await Assert.That(mandatory).IsNotNull();
        using var inbound = host.Rebuild.TryEnter();
        _ = await Assert.That(inbound).IsNotNull();
        _ = await Assert.That(host.Rebuild.TryEnter()).IsNull();
        snapshot.Dispose();
        using var repair = host.Snapshot.TryEnter();
        _ = await Assert.That(repair).IsNotNull();
        snapshot.Dispose();
        _ = await Assert.That(host.Snapshot.TryEnter()).IsNull();
    }

    /// <summary>A blocked sender cannot consume the next group's permit or release somebody else's work.</summary>
    [Test]
    public async Task ReverseAndIndependentPermitsSurviveStalledSender()
    {
        var state = Catalog();
        var clock = new FakeTimeProvider(DateTimeOffset.UnixEpoch);
        var scheduler = new RangeBatchScheduler(clock, 4);
        for (int i = 0; i < 3; i++)
        {
            clock.Advance(TimeSpan.FromSeconds(1));
            scheduler.Observe(true, HandoffPressure.None);
        }

        var first = Candidate(state, 0, 1);
        using var stalled = Take(scheduler, state, first);
        _ = await Assert.That(stalled.MayReuseLocal).IsTrue();
        var conflict = Candidate(state, 0, 2);
        _ = await Assert.That(scheduler.TryAcquire(state, [conflict], "a", out _)).IsFalse();
        using var reverse = Take(scheduler, state, Candidate(state, 1, 0));
        using var shared = Take(scheduler, state, Candidate(state, 2, 1));
        using var independent = Take(scheduler, state, Candidate(state, 3, 4));
        _ = await Assert.That(independent.MayReuseLocal).IsFalse();
        var last = Candidate(state, 4, 3);
        _ = await Assert.That(scheduler.TryAcquire(state, [last], "a", out _)).IsFalse();
        reverse.Dispose();
        using var replacement = Take(scheduler, state, last);
        reverse.Dispose();
        _ = await Assert.That(scheduler.TryAcquire(state, [reverse.Work], "a", out _)).IsFalse();
        _ = await Assert.That(scheduler.TryAcquire(state, [first], "a", out _)).IsFalse();
    }

    /// <summary>Default concurrency is one. Pressure pauses new work, while a frozen generation can still drain.</summary>
    [Test]
    public async Task DefaultIsSerialAndDrainsOnlyExactPendingReservations()
    {
        var state = Catalog();
        var scheduler = new RangeBatchScheduler(TimeProvider.System);
        var first = Candidate(state, 0, 1);
        var second = Candidate(state, 1, 0);
        using (Take(scheduler, state, first))
            _ = await Assert.That(scheduler.TryAcquire(state, [second], "a", out _)).IsFalse();

        scheduler.Observe(false, HandoffPressure.Foreground);
        _ = await Assert.That(scheduler.TryAcquire(state, [first], "a", out _)).IsFalse();
        var frozen = first with { Phase = Phase.Frozen };
        _ = await Assert.That(scheduler.TryAcquire(state, [frozen], "a", out _)).IsFalse();
        var reserved = Reserve(state, first);
        using var drain = Take(scheduler, reserved, frozen);
        _ = await Assert.That(drain.AllowPrecopy).IsFalse();
        _ = await Assert.That(drain.KeyBudget).IsLessThan(64);
    }

    /// <summary>Rotating the drain cursor prevents a repeated refusal starving other pending work.</summary>
    [Test]
    public async Task RefusalsRotateAcrossPendingReservations()
    {
        var state = Catalog();
        var scheduler = new RangeBatchScheduler(TimeProvider.System);
        var first = Candidate(state, 0, 1);
        var second = Candidate(state, 1, 0);
        state = Reserve(Reserve(state, first), second);
        Work[] pending = [first with { Phase = Phase.Frozen }, second with { Phase = Phase.Frozen }];
        for (int i = 0; i < 8; i++)
        {
            using var next = Take(scheduler, state, pending);
            _ = await Assert.That(next.Work).IsEqualTo(pending[i % 2]);
            scheduler.Observe(false, HandoffPressure.Quorum);
        }
    }

    /// <summary>A pressure change during planning must veto the reservation itself on both first and later pages.</summary>
    [Test]
    public async Task RechecksAfterPlanningBeforeReserving(CancellationToken token)
    {
        var state = Catalog();
        var first = Candidate(state, 4, 0);
        bool healthy = true;
        int plans = 0;
        var peers = new RangeHandoffDriver.Peers(
            (_, _, _) => throw new InvalidOperationException(),
            (_, _, _) => throw new InvalidOperationException(),
            (_, _) => throw new InvalidOperationException("Reservation must not be submitted."),
            (_, _) => throw new InvalidOperationException())
        {
            CanReserve = (_, _) => healthy,
            PlanAsync = (_, _, _, _) =>
            {
                plans++;
                healthy = false;
                return Task.FromResult(new RangeBatchFrontier(null, 0, 0, false));
            },
        };
        var driver = new RangeHandoffDriver(new RangeBatchScheduler(TimeProvider.System), "a", peers);
        _ = await Assert.That(await driver.AdvanceAsync(state, [first], token)).IsFalse();
        _ = await Assert.That(await driver.AdvanceAsync(state, [first], token)).IsFalse();
        _ = await Assert.That(plans).IsEqualTo(1);
    }

    [Test]
    public async Task PublishedCursorUsesCurrentHostLoadWithoutRequiringParentStorage(CancellationToken token)
    {
        var clock = new FakeTimeProvider();
        var load = new RangeReservationLoad(clock);
        var state = Catalog();
        var ranges = state.Ranges!;
        var budget = ranges.Metadata.Budget!;
        var hosts = budget.Hosts.ToBuilder();
        for (int i = 0; i < hosts.Count; i++)
            hosts[i] = hosts[i] with { Foreground = new(100, 1, 200, 1) };
        var policy = ranges.Metadata.Policy with { Execution = new(false, false, true, false, false) };
        var metadata = ranges.Metadata with { Policy = policy, Budget = budget with { Hosts = hosts.ToImmutable() } };
        state = state with { Ranges = ranges with { Metadata = metadata } };
        var first = Candidate(state, 4, 0);
        var id = first.Identity;
        var intent = new RangePlacementIntent(id.Plan, policy.Revision, ranges.Revision, RangePlacementKind.Transfer,
            id.Parent.Owner, id.Parent.Id, id.Target.ToString("N"), 0, Guid.Empty, string.Empty, 8000, 9000, 4000, 1000, 1, 30);
        state = new RangePlacementIntentCommand(state.Revision, intent).Apply(state, state.Revision + 1);
        var next = id.Parent with { Id = Guid.NewGuid(), Owner = id.Target, Epoch = 2 };
        var change = new RangeChange(id.Plan, id.Attempt, 1, 1, [id.Parent], [next]) { Through = HandoffBoundary.FromKey("cache", "first"u8) };
        Apply(new(RangeCatalogAction.Reserve, state.Revision, change));
        Apply(new(RangeCatalogAction.Commit, state.Revision, change, new(3, 2), new(5, 2), new string('a', 64)));
        var decision = state.Revision;
        Apply(new(RangeCatalogAction.Publish, state.Revision, change, Decision: decision, Applied: new(6, 2)));
        Apply(new(RangeCatalogAction.Release, state.Revision, change, Decision: decision, Cleanup: new(4, 2)));
        _ = await Assert.That(intent.Eligible(state)).IsFalse();
        var work = RangeHandoffWorker.Pending(state);
        _ = await Assert.That(work[0].Phase).IsEqualTo(Phase.Continuation);
        var samples = Windows();
        _ = load.Observe(state, 3, samples);
        _ = await Assert.That(load.Allows(state, 3, id.Plan)).IsTrue();
        _ = await Assert.That(load.Allows(state, 4, id.Plan)).IsFalse();
        _ = await Assert.That(load.Allows(state with { Revision = state.Revision + 1 }, 3, id.Plan)).IsFalse();
        var peers = new RangeHandoffDriver.Peers(
            (_, _, _) => throw new InvalidOperationException(),
            (_, _, _) => throw new InvalidOperationException(),
            (_, _) => throw new InvalidOperationException("Remote disk is saturated."),
            (_, _) => throw new InvalidOperationException())
        {
            CanReserve = (current, plan) => load.Allows(current, 3, plan),
            PlanAsync = (_, _, _, _) =>
            {
                var remote = samples[1];
                samples[1] = remote with { Resources = remote.Resources with { CatalogDiskBytes = 1000, DiskBytes = 1000 } };
                _ = load.Observe(state, 3, samples);
                return Task.FromResult(new RangeBatchFrontier(null, 0, 0, false));
            },
        };
        var driver = new RangeHandoffDriver(new RangeBatchScheduler(clock), "a", peers);
        _ = await Assert.That(await driver.AdvanceAsync(state, work, token)).IsFalse();
        _ = await Assert.That(load.Allows(state, 3, id.Plan)).IsFalse();
        _ = load.Observe(state, 3, Windows());
        _ = await Assert.That(load.Allows(state, 3, id.Plan)).IsTrue();
        clock.Advance(RangeSamplingPolicy.MaximumAge + TimeSpan.FromSeconds(1));
        _ = await Assert.That(load.Allows(state, 3, id.Plan)).IsFalse();

        void Apply(RangeCatalogCommand command) => state = RangeDecisionLedger.Apply(state, command, state.Revision + 1, 3);

        RangeObservation[] Windows()
        {
            long start = clock.GetTimestamp();
            clock.Advance(RangeSamplingPolicy.Duration);
            var window = new RangeDemandWindow(RangeSamplingPolicy.From(policy), 1, start, clock.GetTimestamp(), true, []);
            var result = new RangeObservation[hosts.Count];
            for (int i = 0; i < hosts.Count; i++)
            {
                var groups = ImmutableArray.CreateBuilder<RangeGroupResources>();
                foreach (var group in state.Groups!.Placements)
                {
                    if (group.EffectiveVoters.Contains(hosts[i].NodeId))
                        groups.Add(new RangeGroupResources(group.Plan.GroupId, group.PreferredVoter, 2, 0, 0, 0, 0, 0, true) { TransferBytes = 0 });
                }

                var resources = new RangeHostResources(RangeSamplingPolicy.Duration.Ticks, 1, 1, 1, 0, 0, 0, [.. groups], true)
                {
                    TransferBytes = 0, CatalogDiskBytes = 0, CatalogNetworkBytes = 0, CatalogFlushTicks = 0,
                };
                result[i] = new RangeObservation(hosts[i].NodeId, state.ClusterId, state.Revision, ranges.Revision, window, resources);
            }

            return result;
        }
    }

    /// <summary>A replacement worker plans only the immediate successor of a released, nonterminal batch.</summary>
    [Test]
    public async Task RebuildNextBatchFromDurableCursor(CancellationToken token)
    {
        var state = Catalog();
        var first = Candidate(state, 4, 0);
        var cursor = HandoffBoundary.FromKey("cache", "first"u8);
        var peers = new RangeHandoffDriver.Peers(
            (_, _, _) => throw new InvalidOperationException(),
            (_, _, _) => throw new InvalidOperationException(),
            (command, _) => Task.FromResult(Apply(command.Range!)),
            (_, _) => throw new InvalidOperationException())
        {
            PlanAsync = (id, _, _, _) => Task.FromResult(id.After == null
                ? new RangeBatchFrontier(cursor, 1, 200, true)
                : new RangeBatchFrontier(null, 0, 0, false)),
        };

        _ = await Assert.That(await Driver().AdvanceAsync(state, [first], token)).IsTrue();
        var change = state.Ranges!.Metadata.Decisions[0].Change;
        _ = await Assert.That(change.Through).IsEqualTo(cursor);
        _ = Apply(new(RangeCatalogAction.Commit, state.Revision, change, new(3, 2), new(5, 2), new string('a', 64)));
        var decision = state.Revision;
        _ = Apply(new(RangeCatalogAction.Publish, state.Revision, change, Decision: decision, Applied: new(6, 2)));
        _ = await Assert.That(RangeHandoffWorker.Pending(state)[0].Phase).IsEqualTo(Phase.Decided);
        _ = Apply(new(RangeCatalogAction.Release, state.Revision, change, Decision: decision, Cleanup: new(4, 2)));
        var work = RangeHandoffWorker.Pending(state);
        _ = await Assert.That(work.Count).IsEqualTo(1);
        _ = await Assert.That(work[0].Phase).IsEqualTo(Phase.Continuation);
        _ = await Assert.That(work[0].Identity.After).IsEqualTo(cursor);
        _ = await Assert.That(new RangeReservationLoad(TimeProvider.System).Allows(state, 3, change.Plan)).IsTrue();
        _ = await Assert.That(await Driver().AdvanceAsync(state, work, token)).IsTrue();
        _ = await Assert.That(await Driver().AdvanceAsync(state, work, token)).IsFalse();
        var final = state.Ranges!.Metadata.Decisions[1].Change;
        _ = await Assert.That(final.After).IsEqualTo(cursor);
        _ = await Assert.That(final.Through).IsNull();
        _ = await Assert.That(final.Plan).IsEqualTo(change.Plan);
        _ = await Assert.That(final.Attempt).IsNotEqualTo(change.Attempt);

        RangeHandoffDriver Driver() => new(new RangeBatchScheduler(TimeProvider.System), "a", peers);
        CatalogCheckpoint Apply(RangeCatalogCommand command) =>
            state = RangeDecisionLedger.Apply(state, command, state.Revision + 1, 3);
    }

    private static Lease Take(RangeBatchScheduler scheduler, CatalogCheckpoint state, params Work[] candidates) =>
        scheduler.TryAcquire(state, candidates, "a", out var lease) ? lease : throw new InvalidOperationException("No permit.");

    private static Work Candidate(CatalogCheckpoint state, int source, int target)
    {
        var routes = state.Ranges!.Routes;
        var parent = routes[source];
        return new Work(new(state.ClusterId, Guid.NewGuid(), Guid.NewGuid(), parent, parent.Start, parent.End,
            routes[target].Owner, 1, 1, null, null), Phase.Fresh);
    }

    private static CatalogCheckpoint Reserve(CatalogCheckpoint state, Work work)
    {
        var id = work.Identity;
        var successor = id.Parent with { Id = Guid.NewGuid(), Owner = id.Target, Epoch = 2 };
        var change = new RangeChange(id.Plan, id.Attempt, 1, 1, [id.Parent], [successor]);
        return RangeDecisionLedger.Apply(state, new(RangeCatalogAction.Reserve, state.Revision, change), state.Revision + 1, 3);
    }

    private static CatalogCheckpoint Catalog()
    {
        var cluster = Guid.NewGuid();
        var hosts = ImmutableArray.CreateBuilder<RangePlacementBudgetHost>();
        var members = ImmutableArray.CreateBuilder<CatalogAdmission>();
        foreach (var name in new[] { "a", "b", "c", "d", "e", "f" })
        {
            var node = new CatalogNodeIdentity(name, Guid.NewGuid(), new Uri($"https://{name}.example:5100"),
                new Uri($"https://{name}.example:6100"), new Uri($"rediss://{name}.example:7100"));
            members.Add(new(node, members.Count < 3 ? Guid.Empty : Guid.NewGuid(), members.Count < 3 ? 1UL : (ulong)members.Count));
            hosts.Add(new(name, node.Incarnation, name, name, true, 64, 32, new(100, 100, 100, 100, 100), default, new(1, 1, 1, 1, 1)));
        }

        var membership = new CatalogMembership(cluster, 5, members.ToImmutable(), rangeFormat: true);
        var groups = ImmutableArray.CreateBuilder<CatalogGroupPlacement>();
        var routes = ImmutableArray.CreateBuilder<RangeRoute>();
        for (int i = 0; i < 5; i++)
        {
            ImmutableArray<string> voters = i < 3 ? ["a", "b", "c"] : ["d", "e", "f"];
            var plan = new CatalogGroupPlan(Guid.NewGuid(), Guid.NewGuid(), voters[0], voters);
            ulong revision = (ulong)(6 + (i * 2));
            groups.Add(new(plan, revision, new(plan.GroupId, plan.OperationId, 2, 2, 1), revision + 1));
            routes.Add(new(Guid.NewGuid(), (ulong)i, i == 4 ? RangeBoundaryCodec.EndOfSpace : (ulong)(i + 1), plan.GroupId, 1));
        }

        var metadata = new RangeCatalogMetadata(new RangeCatalogPolicy(1, 1, false, false, 4000, 8000, 4), [], [], [])
        {
            Budget = new RangePlacementBudget(1, 3, 256, 3, 2, hosts.ToImmutable()),
        };
        return new CatalogCheckpoint(cluster, 16, null, membership)
        {
            Groups = new CatalogGroupDirectory(groups.ToImmutable(), membership, 16),
            Ranges = new RangeCatalogState(16, routes.ToImmutable(), metadata),
        };
    }
}
