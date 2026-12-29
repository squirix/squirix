using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.TestKit;
using Squirix.Testing;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Replication;

public sealed partial class RangePlacementIntentTests
{
    private static readonly string[] SampleNodes = ["alpha", "bravo", "charlie"];

    /// <summary>Checks that aborted split requires cleanup and never starts child transfer.</summary>
    /// <param name="token">Cancels the scenario.</param>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task AbortedSplitCleansUpWithoutTransfer(CancellationToken token)
    {
        var (state, intent) = RangeSteps.Start(RangePlacementKind.SplitAndMove);
        state = RangeSteps.ApplyStep(state, RangePlacementRangeDriver.Next(state, intent)!.Range!);
        var proof = state.Ranges!.Metadata.Decisions[0];
        var peers = new RangeHandoffDriver.Peers(
            static (_, _, _) => throw new InvalidOperationException(),
            static (_, _, _) => throw new InvalidOperationException(),
            (command, _) =>
            {
                state = RangeSteps.ApplyStep(state, command.Range!);
                return Task.FromResult(state);
            },
            static (_, _) => throw new InvalidOperationException())
        {
            GeometryAsync = static (_, _) => throw new RangeGeometryDriver.IndivisibleException(),
        };
        _ = await Assert.That(await RangeGeometryDriver.AdvanceAsync(state, proof, peers, token)).IsTrue();
        _ = await Assert.That(state.Ranges.Metadata.Decisions[0].Aborted).IsTrue();
        _ = await Assert.That(RangeSteps.Close(state, intent)).IsEqualTo(state);
        state = PlacementSetup.Restore(RangeSteps.Release(state, proof.Change, 11));
        _ = await Assert.That(RangeHandoffWorker.Pending(state)).IsEmpty();
        _ = await Assert.That(RangeSteps.Close(state, intent).Ranges!.Metadata.Placement.Completed).IsEqualTo(intent);
        _ = await Assert.That(state.Ranges!.Routes[0].Id).IsEqualTo(Range);
    }

    /// <summary>Checks that neighbor placement cannot combine colocation and merge.</summary>
    /// <param name="colocate">Whether to place both ranges together.</param>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ColocationAndMergeRequireSeparateSteps(bool colocate)
    {
        var (state, intent) = RangeSteps.Start(colocate ? RangePlacementKind.Colocate : RangePlacementKind.Merge);
        if (colocate)
        {
            _ = await Assert.That(RangePlacementRangeDriver.Next(state, intent)).IsNull();
            var change = RangeSteps.Batch(RangeHandoffWorker.Pending(state)[0].Identity);
            state = RangeSteps.PublishTransfer(state, change, 10);
            state = RangeSteps.Release(state, change, 12);
        }
        else
        {
            var reserve = RangePlacementRangeDriver.Next(state, intent)!.Range!;
            state = RangeSteps.ApplyStep(state, reserve);
            state = RangeSteps.PublishGeometry(state, state.Ranges!.Metadata.Decisions[0]);
            state = RangeSteps.Release(state, reserve.Change!, 12);
        }

        var closed = PlacementSetup.Restore(RangeSteps.Close(state, intent));
        _ = await Assert.That(closed.Ranges!.Routes.Length).IsEqualTo(colocate ? 2 : 1);
        _ = await Assert.That(closed.Ranges.Metadata.Placement.Completed).IsEqualTo(intent);
        _ = await Assert.That(closed.Ranges.Metadata.Decisions.Length).IsEqualTo(1);
        _ = await Assert.That(closed.Ranges.Metadata.Decisions[0].Change.IsTransfer).IsEqualTo(colocate);
    }

    /// <summary>Checks that idle is not A missing window.</summary>
    /// <param name="colocate">Whether to place both ranges together.</param>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task IdleIsNotAMissingWindow(bool colocate)
    {
        var (state, intent) = RangeSteps.Start(colocate ? RangePlacementKind.Colocate : RangePlacementKind.Transfer);
        var target = Guid.ParseExact(intent.Target, "N");
        var ranges = state.Ranges!;
        var clock = new FakeTimeProvider();
        var start = clock.GetTimestamp();
        clock.Advance(RangeSamplingPolicy.Duration);
        var demand = new RangeDemandWindow(RangeSamplingPolicy.From(ranges.Metadata.Policy), 1, start, clock.GetTimestamp(), true, []);
        var host = new RangeHostResources(
            RangeSamplingPolicy.Duration.Ticks,
            0,
            0,
            0,
            0,
            0,
            0,
            [
                new RangeGroupResources(Group, "alpha", 1, 0, 0, 0, 0, 0, true) { TransferBytes = 0 },
                new RangeGroupResources(target, "bravo", 1, 0, 0, 0, 0, 0, true) { TransferBytes = 0 },
            ],
            true)
        {
            CatalogNetworkBytes = 0,
            CatalogDiskBytes = 0,
            CatalogFlushTicks = 0,
            TransferBytes = 0,
        };
        var storage = new RangeStorageEstimate[ranges.Routes.Length];
        for (var i = 0; i < storage.Length; i++)
            storage[i] = new RangeStorageEstimate(ranges.Routes[i].Owner, ranges.Routes[i].Id, 0, 0, 0) { Started = start };
        var samples = Array.ConvertAll(SampleNodes, node => new RangeObservation(node, state.ClusterId, state.Revision, ranges.Revision, demand, host) { Storage = storage });
        _ = await Assert.That(RangePlacementRangeDriver.StillUseful(state, intent, samples[..2], clock)).IsNull();
        _ = await Assert.That(RangePlacementRangeDriver.StillUseful(state, intent, samples, clock)).IsEqualTo(colocate);
        var reservation = new RangeReservationLoad(clock);
        _ = await Assert.That(reservation.Observe(state, 1, samples[..2])).IsNull();
        if (!colocate)
        {
            var withdrawal = reservation.Observe(state, 1, samples)!.Intent!;
            var closed = PlacementSetup.Restore(withdrawal.Apply(state, state.Revision + 1));
            _ = await Assert.That(closed.Ranges!.Metadata.Placement.Completed).IsEqualTo(intent);
            _ = await Assert.That(closed.Ranges.Metadata.Decisions).IsEmpty();
        }

        var first = RangeSteps.Batch(RangeHandoffWorker.Pending(state)[0].Identity);
        var reserved = PlacementSetup.Restore(RangeSteps.ApplyStep(state, new RangeCatalogCommand(RangeCatalogAction.Reserve, state.Revision, first)));
        _ = await Assert.That(RangePlacementRangeDriver.Withdraw(reserved, intent)).IsNull();
        _ = await Assert.That(RangePlacementRangeDriver.StillUseful(reserved, intent, samples, clock)).IsNull();
        clock.Advance(RangeSamplingPolicy.MaximumAge + TimeSpan.FromTicks(1));
        _ = await Assert.That(RangePlacementRangeDriver.StillUseful(state, intent, samples, clock)).IsNull();
    }

    /// <summary>Checks that pause between batches resumes only released cursor.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task PauseResumesOnlyReleasedCursor()
    {
        var (state, intent) = RangeSteps.Start(RangePlacementKind.Transfer);
        var old = RangeHandoffWorker.Pending(state)[0].Identity;
        var change = RangeSteps.Batch(old) with { Through = HandoffBoundary.FromKey("cache", "first"u8) };
        state = RangeSteps.PublishTransfer(state, change, 10);
        state = RangeSteps.Pause(state, true);
        _ = await Assert.That(RangeHandoffWorker.Pending(state)[0].Phase).IsEqualTo(RangeBatchScheduler.Phase.Decided);
        state = PlacementSetup.Restore(RangeSteps.Release(state, change, 12));
        _ = await Assert.That(RangeHandoffWorker.Pending(state)).IsEmpty();
        _ = await Assert.That(RangeSteps.Close(state, intent)).IsEqualTo(state);
        state = PlacementSetup.Restore(RangeSteps.Pause(state, false));
        var work = RangeHandoffWorker.Pending(state);
        _ = await Assert.That(work.Count).IsEqualTo(1);
        _ = await Assert.That(work[0].Phase).IsEqualTo(RangeBatchScheduler.Phase.Continuation);
        var next = RangeSteps.Batch(work[0].Identity);
        _ = await Assert.That(next.After).IsEqualTo(change.Through);
        _ = await Assert.That(next.Plan).IsEqualTo(intent.Id);
        _ = await Assert.That(RangeSteps.ApplyStep(state, new RangeCatalogCommand(RangeCatalogAction.Reserve, state.Revision, RangeSteps.Batch(old)))).IsEqualTo(state);
        var forged = state with
        {
            Revision = state.Revision + 1,
            Ranges = state.Ranges! with
            {
                Metadata = state.Ranges.Metadata with { Placement = new RangePlacementQueue(null, 0, intent, state.Revision + 1, 8) },
            },
        };
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(forged, static item => item.Validate());
        state = RangeSteps.PublishTransfer(state, next, 13);
        state = PlacementSetup.Restore(RangeSteps.Release(state, next, 15));
        var completed = PlacementSetup.Restore(RangeSteps.Close(state, intent)).Ranges!.Metadata.Placement;
        _ = await Assert.That(completed.Completed).IsEqualTo(intent);
        var clock = new FakeTimeProvider();
        _ = await Assert.That(completed.Blocked(clock, clock.GetTimestamp())).IsTrue();
    }

    /// <summary>Checks that split requires publication and release before moving right child.</summary>
    /// <param name="paused">Whether automatic placement is paused.</param>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task RightChildWaitsForSplitRelease(bool paused)
    {
        var (state, intent) = RangeSteps.Start(RangePlacementKind.SplitAndMove);
        var reserve = RangePlacementRangeDriver.Next(state, intent)!.Range!;
        var split = reserve.Change!;
        _ = await Assert.That(split.Successors[1].Start).IsEqualTo(intent.Boundary);
        var foreign = split with { Plan = Guid.NewGuid() };
        _ = await Assert.That(RangeSteps.ApplyStep(state, reserve with { Change = foreign })).IsEqualTo(state);
        var different = split with
        {
            Successors = [split.Successors[0] with { End = intent.Boundary + 1 }, split.Successors[1] with { Start = intent.Boundary + 1 }],
        };
        _ = await Assert.That(RangeSteps.ApplyStep(state, reserve with { Change = different })).IsEqualTo(state);
        state = PlacementSetup.Restore(RangeSteps.ApplyStep(state, reserve));
        var proof = state.Ranges!.Metadata.Decisions[0];
        _ = await Assert.That(RangeGeometryDriver.NeedsSplitCheck(state, proof)).IsTrue();
        _ = await Assert.That(RangePlacementRangeDriver.Next(state, intent)).IsNull();
        _ = await Assert.That(RangeHandoffWorker.Pending(state)).IsEmpty();
        state = RangeSteps.PublishGeometry(state, proof);
        _ = await Assert.That(RangeHandoffWorker.Pending(state)).IsEmpty();
        _ = await Assert.That(RangeSteps.Close(state, intent)).IsEqualTo(state);
        if (paused)
            state = RangeSteps.Pause(state, true);

        state = PlacementSetup.Restore(RangeSteps.Release(state, split, 12));
        if (paused)
        {
            _ = await Assert.That(RangeHandoffWorker.Pending(state)).IsEmpty();
            _ = await Assert.That(RangePlacementRangeDriver.Next(state, intent)!.Intent!.Complete).IsTrue();
        }
        else
        {
            state = await RangeSteps.MoveChildAsync(state, intent, split);
        }

        var closed = PlacementSetup.Restore(RangeSteps.Close(state, intent));
        _ = await Assert.That(closed.Ranges!.Metadata.Placement.Completed).IsEqualTo(intent);
        _ = await Assert.That(closed.Ranges.Routes[0]).IsEqualTo(split.Successors[0]);
        _ = await Assert.That(closed.Ranges.Routes[1].Owner == Group).IsEqualTo(paused);
    }

    /// <summary>Checks that split cannot exceed observation capacity.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task SplitCannotExceedObservationCapacity()
    {
        var (state, intent) = RangeSteps.Start(RangePlacementKind.SplitAndMove);
        var routes = new RangeRoute[RangeSamplingPolicy.MaximumCardinality];
        var ranges = state.Ranges!;
        routes[0] = ranges.Routes[0] with { End = intent.Boundary + 1 };
        for (var i = 1; i < routes.Length; i++)
        {
            var start = intent.Boundary + ulong.CreateChecked(i);
            routes[i] = new RangeRoute(Guid.NewGuid(), start, i == routes.Length - 1 ? RangeBoundaryCodec.EndOfSpace : start + 1, Group, 1);
        }

        var full = state with { Ranges = ranges with { Routes = [.. routes] } };
        _ = await Assert.That(intent.Eligible(state)).IsTrue();
        _ = await Assert.That(intent.Eligible(full)).IsFalse();
        _ = await Assert.That(RangePlacementRangeDriver.Next(full, intent)!.Intent!.Complete).IsTrue();
    }

    private static class RangeSteps
    {
        internal static CatalogCheckpoint ApplyStep(CatalogCheckpoint state, RangeCatalogCommand command) => RangeDecisionLedger.Apply(state, command, state.Revision + 1, 2);

        internal static RangeChange Batch(RangeTransferIdentity id) =>
            new(
                id.Plan,
                id.Attempt,
                id.SourceConfiguration,
                id.TargetConfiguration,
                [id.Parent],
                [id.Parent with { Id = Guid.NewGuid(), Owner = id.Target, Epoch = id.Parent.Epoch + 1 }])
            { After = id.After };

        internal static CatalogCheckpoint Close(CatalogCheckpoint state, RangePlacementIntent intent) =>
            new RangePlacementIntentCommand(state.Revision, intent, true).Apply(state, state.Revision + 1);

        internal static async Task<CatalogCheckpoint> MoveChildAsync(CatalogCheckpoint state, RangePlacementIntent intent, RangeChange split)
        {
            var next = RangeHandoffWorker.Pending(state);
            _ = await Assert.That(next.Count).IsEqualTo(1);
            _ = await Assert.That(next[0].Identity.Parent).IsEqualTo(split.Successors[1]);
            _ = await Assert.That(next[0].Identity.Plan).IsEqualTo(intent.Id);
            _ = await Assert.That(Close(state, intent)).IsEqualTo(state);
            _ = await Assert.That(RangePlacementRangeDriver.StillUseful(state, intent, [], new FakeTimeProvider())).IsNull();
            var withdraw = RangePlacementRangeDriver.Withdraw(state, intent)!.Intent!;
            var withdrawn = PlacementSetup.Restore(withdraw.Apply(state, state.Revision + 1));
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
            return state;
        }

        internal static CatalogCheckpoint Pause(CatalogCheckpoint state, bool pause) => ApplyStep(
            state,
            new RangeCatalogCommand(RangeCatalogAction.Policy, state.Revision, Policy: state.Ranges!.Metadata.Policy with { Paused = pause }));

        internal static CatalogCheckpoint PublishGeometry(CatalogCheckpoint state, RangeDecision proof)
        {
            var fence = new RangeGeometryRecord(
                state.ClusterId,
                proof.Change,
                proof.Reservation,
                RangeGeometryStep.Fence,
                new HandoffLogPosition(10, 2),
                new HandoffLogPosition(10, 2));
            state = ApplyStep(state, new RangeCatalogCommand(RangeCatalogAction.Commit, state.Revision, proof.Change, fence.Position, Digest: fence.FenceDigest()));
            return ApplyStep(
                state,
                new RangeCatalogCommand(RangeCatalogAction.Publish, state.Revision, proof.Change, Decision: state.Revision, Applied: new HandoffLogPosition(11, 2)));
        }

        internal static CatalogCheckpoint PublishTransfer(CatalogCheckpoint state, RangeChange change, ulong start)
        {
            state = ApplyStep(state, new RangeCatalogCommand(RangeCatalogAction.Reserve, state.Revision, change));
            state = ApplyStep(
                state,
                new RangeCatalogCommand(
                    RangeCatalogAction.Commit,
                    state.Revision,
                    change,
                    new HandoffLogPosition(start, 2),
                    new HandoffLogPosition(start, 2),
                    new string('a', 64)));
            return ApplyStep(
                state,
                new RangeCatalogCommand(RangeCatalogAction.Publish, state.Revision, change, Decision: state.Revision, Applied: new HandoffLogPosition(start + 1, 2)));
        }

        internal static CatalogCheckpoint Release(CatalogCheckpoint state, RangeChange change, ulong cleanup) => ApplyStep(
            state,
            new RangeCatalogCommand(
                RangeCatalogAction.Release,
                state.Revision,
                change,
                Decision: state.Ranges!.Metadata.Decisions[^1].Decision,
                Cleanup: new HandoffLogPosition(cleanup, 2)));

        internal static (CatalogCheckpoint State, RangePlacementIntent Intent) Start(RangePlacementKind kind)
        {
            var (state, genesis) = PlacementSetup.Create();
            var target = Guid.NewGuid();
            var plan = new CatalogGroupPlan(Guid.NewGuid(), target, "bravo", ["alpha", "bravo", "charlie"]);
            var ready = new CatalogGroupPlacement(plan, 5, new CatalogGroupProof(target, plan.OperationId, 2, 2, 1), 6);
            var groups = new CatalogGroupDirectory(state.Groups!.Placements.Add(ready), state.Membership!, 7);
            var ranges = state.Ranges!;
            var route = ranges.Routes[0];
            var pair = kind is RangePlacementKind.Merge or RangePlacementKind.Colocate;
            var neighbor = Guid.NewGuid();
            const ulong cut = 1UL << 63;
            var right = route with { Id = neighbor, Start = cut, Owner = kind == RangePlacementKind.Merge ? Group : target };
            var policy = ranges.Metadata.Policy with { Execution = new RangePlacementExecution(false, false, true, true, true) };
            state = state with
            {
                Revision = 7,
                Groups = groups,
                Ranges = ranges with
                {
                    Revision = 7,
                    Metadata = ranges.Metadata with { Policy = policy },
                    Routes = pair ? [route with { End = cut }, right] : [route],
                },
            };
            var intent = Move with
            {
                Kind = kind,
                LeaderTerm = 0,
                MapRevision = 7,
                Target = kind == RangePlacementKind.Merge ? string.Empty : target.ToString("N"),
                Neighbor = pair ? neighbor : Guid.Empty,
                Boundary = kind == RangePlacementKind.SplitAndMove ? cut : 0,
            };
            return (PlacementSetup.Restore(PlacementSetup.Replay(state, genesis, new RangePlacementIntentCommand(state.Revision, intent))), intent);
        }
    }
}
