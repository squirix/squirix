using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Testing;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Replication;

public sealed partial class RangePlacementIntentTests
{
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task IdleIsNotAMissingWindow(bool colocate)
    {
        var (state, intent) = Start(colocate ? RangePlacementKind.Colocate : RangePlacementKind.Transfer);
        var target = Guid.ParseExact(intent.Target, "N");
        var ranges = state.Ranges!;
        var clock = new FakeTimeProvider();
        long start = clock.GetTimestamp();
        clock.Advance(RangeSamplingPolicy.Duration);
        var demand = new RangeDemandWindow(RangeSamplingPolicy.From(ranges.Metadata.Policy), 1, start, clock.GetTimestamp(), true, []);
        var host = new RangeHostResources(RangeSamplingPolicy.Duration.Ticks, 0, 0, 0, 0, 0, 0,
            [new(Group, "alpha", 1, 0, 0, 0, 0, 0, true) { TransferBytes = 0 },
             new(target, "bravo", 1, 0, 0, 0, 0, 0, true) { TransferBytes = 0 }], true)
        {
            CatalogNetworkBytes = 0, CatalogDiskBytes = 0, CatalogFlushTicks = 0, TransferBytes = 0,
        };
        var storage = new RangeStorageEstimate[ranges.Routes.Length];
        for (int i = 0; i < storage.Length; i++)
            storage[i] = new(ranges.Routes[i].Owner, ranges.Routes[i].Id, 0, 0, 0) { Started = start };
        var samples = Array.ConvertAll(new[] { "alpha", "bravo", "charlie" },
            node => new RangeObservation(node, state.ClusterId, state.Revision, ranges.Revision, demand, host) { Storage = storage });
        _ = await Assert.That(RangePlacementRangeDriver.StillUseful(state, intent, samples[..2], clock)).IsNull();
        _ = await Assert.That(RangePlacementRangeDriver.StillUseful(state, intent, samples, clock)).IsEqualTo((bool?)colocate);
        var reservation = new RangeReservationLoad(clock);
        _ = await Assert.That(reservation.Observe(state, 1, samples[..2])).IsNull();
        if (!colocate)
        {
            var withdrawal = reservation.Observe(state, 1, samples)!.Intent!;
            var closed = Restore(withdrawal.Apply(state, state.Revision + 1));
            _ = await Assert.That(closed.Ranges!.Metadata.Placement.Completed).IsEqualTo(intent);
            _ = await Assert.That(closed.Ranges.Metadata.Decisions).IsEmpty();
        }

        var first = Batch(RangeHandoffWorker.Pending(state)[0].Identity);
        var reserved = Restore(ApplyStep(state, new(RangeCatalogAction.Reserve, state.Revision, first)));
        _ = await Assert.That(RangePlacementRangeDriver.Withdraw(reserved, intent)).IsNull();
        _ = await Assert.That(RangePlacementRangeDriver.StillUseful(reserved, intent, samples, clock)).IsNull();
        clock.Advance(RangeSamplingPolicy.MaximumAge + TimeSpan.FromTicks(1));
        _ = await Assert.That(RangePlacementRangeDriver.StillUseful(state, intent, samples, clock)).IsNull();
    }

    [Test]
    public async Task SplitCannotExceedObservationCapacity()
    {
        var (state, intent) = Start(RangePlacementKind.SplitAndMove);
        var routes = new RangeRoute[RangeSamplingPolicy.MaximumCardinality];
        var ranges = state.Ranges!;
        routes[0] = ranges.Routes[0] with { End = intent.Boundary + 1 };
        for (int i = 1; i < routes.Length; i++)
        {
            ulong start = intent.Boundary + (ulong)i;
            routes[i] = new RangeRoute(Guid.NewGuid(), start, i == routes.Length - 1 ? RangeBoundaryCodec.EndOfSpace : start + 1, Group, 1);
        }

        var full = state with { Ranges = ranges with { Routes = [.. routes] } };
        _ = await Assert.That(intent.Eligible(state)).IsTrue();
        _ = await Assert.That(intent.Eligible(full)).IsFalse();
        _ = await Assert.That(RangePlacementRangeDriver.Next(full, intent)!.Intent!.Complete).IsTrue();
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task SplitRequiresPublicationAndReleaseBeforeMovingRightChild(bool paused)
    {
        var (state, intent) = Start(RangePlacementKind.SplitAndMove);
        var reserve = RangePlacementRangeDriver.Next(state, intent)!.Range!;
        var split = reserve.Change!;
        _ = await Assert.That(split.Successors[1].Start).IsEqualTo(intent.Boundary);
        var foreign = split with { Plan = Guid.NewGuid() };
        _ = await Assert.That(ApplyStep(state, reserve with { Change = foreign })).IsEqualTo(state);
        var different = split with
        {
            Successors = [split.Successors[0] with { End = intent.Boundary + 1 }, split.Successors[1] with { Start = intent.Boundary + 1 }],
        };
        _ = await Assert.That(ApplyStep(state, reserve with { Change = different })).IsEqualTo(state);
        state = Restore(ApplyStep(state, reserve));
        var proof = state.Ranges!.Metadata.Decisions[0];
        _ = await Assert.That(RangeGeometryDriver.NeedsSplitCheck(state, proof)).IsTrue();
        _ = await Assert.That(RangePlacementRangeDriver.Next(state, intent)).IsNull();
        _ = await Assert.That(RangeHandoffWorker.Pending(state)).IsEmpty();
        state = PublishGeometry(state, proof);
        _ = await Assert.That(RangeHandoffWorker.Pending(state)).IsEmpty();
        _ = await Assert.That(Close(state, intent)).IsEqualTo(state);
        if (paused)
            state = Pause(state, true);

        state = Restore(Release(state, split, 12));
        if (paused)
        {
            _ = await Assert.That(RangeHandoffWorker.Pending(state)).IsEmpty();
            _ = await Assert.That(RangePlacementRangeDriver.Next(state, intent)!.Intent!.Complete).IsTrue();
        }
        else
        {
            var next = RangeHandoffWorker.Pending(state);
            _ = await Assert.That(next.Count).IsEqualTo(1);
            _ = await Assert.That(next[0].Identity.Parent).IsEqualTo(split.Successors[1]);
            _ = await Assert.That(next[0].Identity.Plan).IsEqualTo(intent.Id);
            _ = await Assert.That(Close(state, intent)).IsEqualTo(state);
            _ = await Assert.That(RangePlacementRangeDriver.StillUseful(state, intent, [], new FakeTimeProvider())).IsNull();
            var withdraw = RangePlacementRangeDriver.Withdraw(state, intent)!.Intent!;
            var withdrawn = Restore(withdraw.Apply(state, state.Revision + 1));
            _ = await Assert.That(withdrawn.Ranges!.Metadata.Placement.Completed).IsEqualTo(intent);
            _ = await Assert.That(RangeHandoffWorker.Pending(withdrawn)).IsEmpty();
            var change = Batch(next[0].Identity);
            state = PublishTransfer(state, change, 13);
            _ = await Assert.That(RangePlacementRangeDriver.Withdraw(state, intent)).IsNull();
            _ = await Assert.That(withdraw.Apply(state, state.Revision + 1)).IsEqualTo(state);
            var late = withdraw with { ExpectedRevision = state.Revision };
            _ = await Assert.That(late.Apply(state, state.Revision + 1)).IsEqualTo(state);
            state = Release(state, change, 15);
            _ = await Assert.That(state.Ranges!.Routes[1].Owner.ToString("N")).IsEqualTo(intent.Target);
        }

        var closed = Restore(Close(state, intent));
        _ = await Assert.That(closed.Ranges!.Metadata.Placement.Completed).IsEqualTo(intent);
        _ = await Assert.That(closed.Ranges.Routes[0]).IsEqualTo(split.Successors[0]);
        _ = await Assert.That(closed.Ranges.Routes[1].Owner == Group).IsEqualTo(paused);
    }

    [Test]
    public async Task AbortedSplitRequiresCleanupAndNeverStartsChildTransfer(CancellationToken token)
    {
        var (state, intent) = Start(RangePlacementKind.SplitAndMove);
        state = ApplyStep(state, RangePlacementRangeDriver.Next(state, intent)!.Range!);
        var proof = state.Ranges!.Metadata.Decisions[0];
        var peers = new RangeHandoffDriver.Peers((_, _, _) => throw new InvalidOperationException(),
            (_, _, _) => throw new InvalidOperationException(),
            (command, _) => Task.FromResult(state = ApplyStep(state, command.Range!)),
            (_, _) => throw new InvalidOperationException())
        {
            GeometryAsync = (_, _) => throw new RangeGeometryDriver.IndivisibleException(),
        };
        _ = await Assert.That(await RangeGeometryDriver.AdvanceAsync(state, proof, peers, token)).IsTrue();
        _ = await Assert.That(state.Ranges!.Metadata.Decisions[0].Aborted).IsTrue();
        _ = await Assert.That(Close(state, intent)).IsEqualTo(state);
        state = Restore(Release(state, proof.Change, 11));
        _ = await Assert.That(RangeHandoffWorker.Pending(state)).IsEmpty();
        _ = await Assert.That(Close(state, intent).Ranges!.Metadata.Placement.Completed).IsEqualTo(intent);
        _ = await Assert.That(state.Ranges!.Routes[0].Id).IsEqualTo(Range);
    }

    [Test]
    public async Task PauseBetweenBatchesResumesOnlyReleasedCursor()
    {
        var (state, intent) = Start(RangePlacementKind.Transfer);
        var old = RangeHandoffWorker.Pending(state)[0].Identity;
        var change = Batch(old) with { Through = HandoffBoundary.FromKey("cache", "first"u8) };
        state = PublishTransfer(state, change, 10);
        state = Pause(state, true);
        _ = await Assert.That(RangeHandoffWorker.Pending(state)[0].Phase).IsEqualTo(RangeBatchScheduler.Phase.Decided);
        state = Restore(Release(state, change, 12));
        _ = await Assert.That(RangeHandoffWorker.Pending(state)).IsEmpty();
        _ = await Assert.That(Close(state, intent)).IsEqualTo(state);
        state = Restore(Pause(state, false));
        var work = RangeHandoffWorker.Pending(state);
        _ = await Assert.That(work.Count).IsEqualTo(1);
        _ = await Assert.That(work[0].Phase).IsEqualTo(RangeBatchScheduler.Phase.Continuation);
        var next = Batch(work[0].Identity);
        _ = await Assert.That(next.After).IsEqualTo(change.Through);
        _ = await Assert.That(next.Plan).IsEqualTo(intent.Id);
        _ = await Assert.That(ApplyStep(state, new(RangeCatalogAction.Reserve, state.Revision, Batch(old)))).IsEqualTo(state);
        var forged = state with { Revision = state.Revision + 1, Ranges = state.Ranges! with
        {
            Metadata = state.Ranges.Metadata with { Placement = new(null, 0, intent, state.Revision + 1, 8) },
        } };
        _ = await Assert.That(() => forged.Validate()).Throws<InvalidDataException>();
        state = PublishTransfer(state, next, 13);
        state = Restore(Release(state, next, 15));
        var completed = Restore(Close(state, intent)).Ranges!.Metadata.Placement;
        _ = await Assert.That(completed.Completed).IsEqualTo(intent);
        var clock = new FakeTimeProvider();
        _ = await Assert.That(completed.Blocked(clock, clock.GetTimestamp())).IsTrue();
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task NeighborPlacementCannotCombineColocationAndMerge(bool colocate)
    {
        var (state, intent) = Start(colocate ? RangePlacementKind.Colocate : RangePlacementKind.Merge);
        if (colocate)
        {
            _ = await Assert.That(RangePlacementRangeDriver.Next(state, intent)).IsNull();
            var change = Batch(RangeHandoffWorker.Pending(state)[0].Identity);
            state = PublishTransfer(state, change, 10);
            state = Release(state, change, 12);
        }
        else
        {
            var reserve = RangePlacementRangeDriver.Next(state, intent)!.Range!;
            state = ApplyStep(state, reserve);
            state = PublishGeometry(state, state.Ranges!.Metadata.Decisions[0]);
            state = Release(state, reserve.Change!, 12);
        }

        var closed = Restore(Close(state, intent));
        _ = await Assert.That(closed.Ranges!.Routes.Length).IsEqualTo(colocate ? 2 : 1);
        _ = await Assert.That(closed.Ranges.Metadata.Placement.Completed).IsEqualTo(intent);
        _ = await Assert.That(closed.Ranges.Metadata.Decisions.Length).IsEqualTo(1);
        _ = await Assert.That(closed.Ranges.Metadata.Decisions[0].Change.IsTransfer).IsEqualTo(colocate);
    }

    private static (CatalogCheckpoint, RangePlacementIntent) Start(RangePlacementKind kind)
    {
        var (state, genesis) = Create();
        var target = Guid.NewGuid();
        var plan = new CatalogGroupPlan(Guid.NewGuid(), target, "bravo", ["alpha", "bravo", "charlie"]);
        var ready = new CatalogGroupPlacement(plan, 5, new CatalogGroupProof(target, plan.OperationId, 2, 2, 1), 6);
        var groups = new CatalogGroupDirectory(state.Groups!.Placements.Add(ready), state.Membership!, 7);
        var ranges = state.Ranges!;
        var route = ranges.Routes[0];
        bool pair = kind is RangePlacementKind.Merge or RangePlacementKind.Colocate;
        var neighbor = Guid.NewGuid();
        const ulong cut = 1UL << 63;
        var right = route with { Id = neighbor, Start = cut, Owner = kind == RangePlacementKind.Merge ? Group : target };
        var policy = ranges.Metadata.Policy with { Execution = new(false, false, true, true, true) };
        state = state with
        {
            Revision = 7, Groups = groups, Ranges = ranges with
            {
                Revision = 7, Metadata = ranges.Metadata with { Policy = policy },
                Routes = pair ? [route with { End = cut }, right] : [route],
            },
        };
        var intent = Move with
        {
            Kind = kind, LeaderTerm = 0, MapRevision = 7, Target = kind == RangePlacementKind.Merge ? string.Empty : target.ToString("N"),
            Neighbor = pair ? neighbor : Guid.Empty, Boundary = kind == RangePlacementKind.SplitAndMove ? cut : 0,
        };
        return (Restore(Replay(state, genesis, new(state.Revision, intent))), intent);
    }

    private static CatalogCheckpoint Close(CatalogCheckpoint state, RangePlacementIntent intent) =>
        new RangePlacementIntentCommand(state.Revision, intent, Complete: true).Apply(state, state.Revision + 1);

    private static CatalogCheckpoint Pause(CatalogCheckpoint state, bool pause) =>
        ApplyStep(state, new(RangeCatalogAction.Policy, state.Revision, Policy: state.Ranges!.Metadata.Policy with { Paused = pause }));

    private static CatalogCheckpoint ApplyStep(CatalogCheckpoint state, RangeCatalogCommand command) =>
        RangeDecisionLedger.Apply(state, command, state.Revision + 1, 2);

    private static CatalogCheckpoint Release(CatalogCheckpoint state, RangeChange change, ulong cleanup) =>
        ApplyStep(state, new(RangeCatalogAction.Release, state.Revision, change,
            Decision: state.Ranges!.Metadata.Decisions[^1].Decision, Cleanup: new(cleanup, 2)));

    private static CatalogCheckpoint PublishGeometry(CatalogCheckpoint state, RangeDecision proof)
    {
        var fence = new RangeGeometryRecord(state.ClusterId, proof.Change, proof.Reservation, RangeGeometryStep.Fence, new(10, 2), new(10, 2));
        state = ApplyStep(state, new(RangeCatalogAction.Commit, state.Revision, proof.Change, Barrier: fence.Position, Digest: fence.FenceDigest()));
        return ApplyStep(state, new(RangeCatalogAction.Publish, state.Revision, proof.Change, Decision: state.Revision, Applied: new(11, 2)));
    }

    private static RangeChange Batch(RangeTransferIdentity id) =>
        new(id.Plan, id.Attempt, id.SourceConfiguration, id.TargetConfiguration, [id.Parent],
            [id.Parent with { Id = Guid.NewGuid(), Owner = id.Target, Epoch = id.Parent.Epoch + 1 }]) { After = id.After };

    private static CatalogCheckpoint PublishTransfer(CatalogCheckpoint state, RangeChange change, ulong start)
    {
        state = ApplyStep(state, new(RangeCatalogAction.Reserve, state.Revision, change));
        state = ApplyStep(state, new(RangeCatalogAction.Commit, state.Revision, change, Barrier: new(start, 2),
            Ready: new(start, 2), Digest: new string('a', 64)));
        return ApplyStep(state, new(RangeCatalogAction.Publish, state.Revision, change, Decision: state.Revision, Applied: new(start + 1, 2)));
    }
}
