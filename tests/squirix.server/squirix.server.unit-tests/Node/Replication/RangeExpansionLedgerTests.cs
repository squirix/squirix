using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Clustering;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.TestKit;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.UnitTests.Node.Replication.RangeExpansionSetup;

namespace Squirix.Server.UnitTests.Node.Replication;

/// <summary>Exercises the operator plan through the replicated range reducer and the restart codec.</summary>
public sealed partial class RangeExpansionLedgerTests
{
    /// <summary>Each founder publishes both children together, including after replay of every catalog command.</summary>
    [Test]
    public async Task CombinedExpansionRetiresOnlyFounders()
    {
        var state = Create(out var target);
        var founders = state.Ranges!.Routes;
        state = Apply(state, new RangeCatalogCommand(RangeCatalogAction.Expand, state.Revision, Group: target.GroupId));
        var accepted = state.Revision;
        foreach (var parent in founders)
        {
            var expansion = Expansion(state);
            var split = expansion.Split(state)!;
            var change = expansion.Combine(state, split.Change!);
            var id = RangeHandoffProof.Identity(state.ClusterId, change);
            _ = await Assert.That(id.Parent).IsEqualTo(parent);
            _ = await Assert.That(id.Start).IsEqualTo(change.Destination.Start);
            _ = await Assert.That(RangeParticipant.Planning.CanPlan(state, id)).IsTrue();
            _ = await Assert.That(RangeParticipant.Planning.CanPlan(state, id with { Start = id.Start - 1 })).IsFalse();
            _ = await Assert.That(RangeServingPrefix.Inside(id, id.Start - 1, "cache", "left")).IsFalse();
            _ = await Assert.That(RangeServingPrefix.Inside(id, id.Start, "cache", "right")).IsTrue();
            var opened = Apply(state, split with { Change = change });
            var pending = RangeHandoffWorker.Pending(opened);
            _ = await Assert.That(pending.Count).IsEqualTo(1);
            _ = await Assert.That(pending[0].Identity).IsEqualTo(id);
            state = await CompleteAsync(state, split with { Change = change });
            _ = await Assert.That(state.Ranges!.Routes.Contains(change.Successors[0])).IsTrue();
            _ = await Assert.That(state.Ranges.Routes.Contains(change.Destination)).IsTrue();
        }

        _ = await Assert.That(state.Revision).IsEqualTo(accepted + (4UL * ulong.CreateChecked(founders.Length)));
        _ = await Assert.That(Expansion(state).Completed).IsEqualTo(state.Revision);
        _ = await Assert.That(state.Ranges!.Metadata.Retired.Length).IsEqualTo(founders.Length);
        _ = await Assert.That(state.Ranges.Metadata.Decisions.Length).IsEqualTo(founders.Length);
    }

    /// <summary>A combined change cannot borrow another plan, move the cut or publish a stale generation.</summary>
    [Test]
    public async Task CombinedExpansionRequiresExactSuffix()
    {
        var initial = Create(out var target);
        var state = Apply(initial, new RangeCatalogCommand(RangeCatalogAction.Expand, initial.Revision, Group: target.GroupId));
        var expansion = Expansion(state);
        var split = expansion.Split(state)!;
        var combined = expansion.Combine(state, split.Change!);
        var left = combined.Successors[0];
        var right = combined.Destination;
        Reject(initial, split with { ExpectedRevision = initial.Revision, Change = combined });
        Reject(state, split with { Change = combined with { Plan = Id(101) } });
        Reject(state, split with { Change = combined with { Successors = [left with { End = left.End - 1 }, right with { Start = right.Start - 1 }] } });
        Reject(state, split with { Change = combined with { Successors = [left, right with { Epoch = left.Epoch }] } });
        Reject(state, split with { Change = combined with { Successors = [left with { Owner = target.GroupId }, right] } });
        Reject(state, split with { Change = combined with { TargetConfiguration = combined.TargetConfiguration + 1 } });
        var reserved = Apply(state, split with { Change = combined });
        var aborted = Apply(reserved, new RangeCatalogCommand(RangeCatalogAction.Abort, reserved.Revision, combined));
        var released = Apply(aborted, new RangeCatalogCommand(RangeCatalogAction.Release, aborted.Revision, combined, Decision: aborted.Revision, Cleanup: new HandoffLogPosition(200, 4)));
        _ = await Assert.That(released.Ranges!.Routes.AsSpan().SequenceEqual(initial.Ranges!.Routes.AsSpan())).IsTrue();
        _ = await Assert.That(Expansion(released).ExportFailures(released.Ranges.Metadata)).IsEqualTo(1);
        var fallback = Expansion(released).Split(released)!;
        _ = await Assert.That(fallback.Change!.Parents[0]).IsEqualTo(combined.Parents[0]);
        var divided = await CompleteAsync(released, fallback);
        _ = await Assert.That(Expansion(divided).ExportFailures(divided.Ranges!.Metadata)).IsEqualTo(1);
        var retry = Expansion(divided).Transfer(divided)!;
        _ = await Assert.That(retry.Parent).IsEqualTo(fallback.Change.Successors[1]);
        _ = await Assert.That(retry.Start).IsEqualTo(combined.Destination.Start);
        _ = await Assert.That(retry.End).IsEqualTo(combined.Destination.End);
    }

    /// <summary>A failed export releases the source but cannot start an unlimited retry loop across elections.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task OversizedBatchStopsAfterOneSmallerRetry(CancellationToken token)
    {
        var state = Create(out var target);
        state = Apply(state, new RangeCatalogCommand(RangeCatalogAction.Expand, state.Revision, Group: target.GroupId));
        state = await CompleteAsync(state, Expansion(state).Split(state)!);
        var owner = state.Ranges!.Routes[1];
        for (var attempt = 0; attempt < 2; attempt++)
        {
            var id = Expansion(state).Transfer(state)!;
            var moved = owner with { Id = Id(150 + attempt), Epoch = owner.Epoch + 1, Owner = target.GroupId };
            var change = new RangeChange(id.Plan, id.Attempt, id.SourceConfiguration, id.TargetConfiguration, [owner], [moved]);
            state = Apply(state, new RangeCatalogCommand(RangeCatalogAction.Reserve, state.Revision, change));
            state = Apply(state, new RangeCatalogCommand(RangeCatalogAction.Abort, state.Revision, change));
            state = Apply(
                state,
                new RangeCatalogCommand(RangeCatalogAction.Release, state.Revision, change, Decision: state.Revision, Cleanup: new HandoffLogPosition(state.Revision * 10, 4)));
            _ = await Assert.That(state.Ranges!.Routes[1]).IsEqualTo(owner);
            _ = await Assert.That(Expansion(state).ExportFailures(state.Ranges.Metadata)).IsEqualTo(attempt + 1);
        }

        _ = await Assert.That(Expansion(state).Transfer(state)).IsNull();
        _ = await Assert.That(new PlacementPolicy(state, "Unknown").ExpansionBlocked).IsTrue();
        var retry = new ExpandCommand(new ExpandRequest
        {
            ClusterId = state.ClusterId,
            ExpectedCatalogRevision = 1,
            ExpectedPolicyRevision = 1,
            TargetGroupId = target.GroupId,
        });
        var stalled = retry.Prepare(state, out var proposal);
        _ = await Assert.That(proposal).IsNull();
        _ = await Assert.That(stalled?.Code).IsEqualTo(CommandCode.Blocked);
        _ = await Assert.That(stalled?.Outcome).IsEqualTo(CommandOutcome.Accepted);
        var cluster = new Clustering.Cluster(null, token);
        var result = await cluster.WaitAsync(stalled!, token);
        _ = await Assert.That(result.Code).IsEqualTo(CommandCode.Blocked);
        _ = await Assert.That(result.Operation?.Reason).IsEqualTo("ExportFailures");
        _ = await Assert.That(GroupCommands.Expansion(state, owner.Owner)?.Code).IsEqualTo(CommandCode.OperationConflict);
        var blocked = new Snapshot(new Topology(), state, string.Empty, token).Expansion!;
        var query = new PageQuery { TargetGroupId = target.GroupId };
        var operation = ClusterOperationReader.Read(state, query, token).Operations![0];
        _ = await Assert.That(operation.Status).IsEqualTo(OperationState.Blocked);
        _ = await Assert.That(operation.OperationId).IsEqualTo(blocked.OperationId);
        _ = await Assert.That(operation.TerminalRevision).IsNull();
        _ = await Assert.That(blocked.IsBlocked).IsTrue();
        _ = await Assert.That(blocked.CompletedRevision).IsNull();
        state = Pause(Pause(state, true), false);
        var resumed = retry.Prepare(state, out _);
        _ = await Assert.That(resumed?.Code).IsEqualTo(CommandCode.Accepted);
        _ = await Assert.That(resumed?.Operation?.OperationRef).IsEqualTo(stalled!.Operation!.OperationRef);
        _ = await Assert.That(Expansion(state).Transfer(state)).IsNotNull();
    }

    /// <summary>Pause blocks admission and fresh work without cancelling an already reserved split.</summary>
    [Test]
    public async Task PauseAndStaleClaimsRespectThePlan()
    {
        var state = Create(out var target);
        state = Pause(state, true);
        Reject(state, new RangeCatalogCommand(RangeCatalogAction.Expand, state.Revision, Group: target.GroupId));
        state = Pause(state, false);
        state = Apply(state, new RangeCatalogCommand(RangeCatalogAction.Expand, state.Revision, Group: target.GroupId));
        var pending = Expansion(state).Split(state)!;
        state = Pause(state, true);
        _ = await Assert.That(Expansion(state).Split(state)).IsNull();
        Reject(state, pending with { ExpectedRevision = state.Revision });
        state = Pause(state, false);
        Reject(state, pending);
        state = await CompleteAsync(state, Expansion(state).Split(state)!, true);
        _ = await Assert.That(Expansion(state).Transfer(state)).IsNull();
        state = Pause(state, false);
        _ = await Assert.That(Expansion(state).Transfer(state)).IsNotNull();
    }

    /// <summary>A pending reservation must belong to this expansion and cannot claim terminal cleanup.</summary>
    [Test]
    public void RefusesForgedPendingHistory()
    {
        var state = Create(out var target);
        state = Apply(state, new RangeCatalogCommand(RangeCatalogAction.Expand, state.Revision, Group: target.GroupId));
        var reserved = Apply(state, Expansion(state).Split(state)!);
        var metadata = reserved.Ranges!.Metadata;
        History.RejectCheckpoint(reserved, History.ReplaceLastPlan(metadata));
        History.RejectCheckpoint(reserved, metadata with { Expansion = Expansion(reserved) with { Completed = reserved.Revision } });
    }

    /// <summary>A new group cannot consume the next copy budget between a split and the transfer.</summary>
    [Test]
    public async Task ReservesStagingHeadroomBetweenBatches()
    {
        var state = Create(out var target);
        var ranges = state.Ranges!;
        var budget = ranges.Metadata.Budget!;
        var hosts = budget.Hosts.ToBuilder();
        for (var i = 0; i < hosts.Count; i++)
        {
            var host = hosts[i];
            hosts[i] = host with { Capacity = host.Capacity with { Disk = 10 * host.PerReplica.Disk } };
        }

        budget = budget with { Hosts = hosts.ToImmutable() };
        state = state with { Ranges = ranges with { Metadata = ranges.Metadata with { Budget = budget } } };
        var fifth = RangeGroupAllocation.CreateOnline(state.ClusterId, Id(120), "alpha", target.Voters);
        _ = await Assert.That(budget.Allows(state, fifth)).IsTrue();
        _ = await Assert.That(hosts[0].Fits(5, copies: 3, admission: true)).IsFalse();

        state = Apply(state, new RangeCatalogCommand(RangeCatalogAction.Expand, state.Revision, Group: target.GroupId));
        state = await CompleteAsync(state, Expansion(state).Split(state)!);
        _ = await Assert.That(budget.Allows(state, fifth)).IsFalse();
        _ = await Assert.That(budget.AllowsTransfer(state, ranges.Routes[0].Owner, target.GroupId)).IsTrue();
    }

    /// <summary>Every catalog transition survives recovery, including publication before cleanup.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task ResumesThroughFinalRelease(CancellationToken token)
    {
        var state = Create(out var target);
        var original = state.Ranges!.Routes;
        var begin = new RangeCatalogCommand(RangeCatalogAction.Expand, state.Revision, Group: target.GroupId);
        Reject(state, begin with { ExpectedRevision = state.Revision - 1 });
        Reject(state, begin with { Group = original[0].Owner });
        state = Apply(state, begin);
        var accepted = state.Revision;
        Reject(state, begin with { ExpectedRevision = accepted });
        _ = await Assert.That(Expansion(state)).IsEqualTo(new RangeExpansion(target.GroupId, target.OperationId, accepted));
        for (var i = 0; i < original.Length; i++)
        {
            await History.VerifyClearAsync(state, false);
            var split = Expansion(state).Split(state)!;
            var change = split.Change!;
            _ = await Assert.That(change.Parents[0]).IsEqualTo(original[i]);
            _ = await Assert.That(change.Plan).IsEqualTo(target.OperationId);
            _ = await Assert.That(RangeDecisionLedger.Uses(state, original[i].Owner)).IsTrue();
            Reject(state, split with { Change = change with { Plan = Id(101) } });
            state = await CompleteAsync(state, split);
            await History.VerifyClearAsync(state, false);

            var transfer = Expansion(state).Transfer(state)!;
            _ = await Assert.That(transfer.Parent).IsEqualTo(change.Successors[1]);
            _ = await Assert.That(transfer.Plan).IsEqualTo(target.OperationId);
            var moved = transfer.Parent with { Id = Id(80 + i), Owner = transfer.Target, Epoch = transfer.Parent.Epoch + 1 };
            var move = new RangeChange(transfer.Plan, transfer.Attempt, transfer.SourceConfiguration, transfer.TargetConfiguration, [transfer.Parent], [moved]);
            state = await CompleteAsync(state, new RangeCatalogCommand(RangeCatalogAction.Reserve, state.Revision, move));
            _ = await Assert.That(state.Ranges!.Routes[i * 2]).IsEqualTo(change.Successors[0]);
            _ = await Assert.That(state.Ranges.Routes[(i * 2) + 1]).IsEqualTo(moved);
        }

        _ = await Assert.That(Expansion(state)).IsEqualTo(new RangeExpansion(target.GroupId, target.OperationId, accepted, state.Revision));
        await History.VerifyClearAsync(state, true);
        _ = await Assert.That(Expansion(state).Split(state)).IsNull();
        _ = await Assert.That(Expansion(state).Transfer(state)).IsNull();
        _ = await Assert.That(RangeDecisionLedger.Uses(state, target.GroupId)).IsFalse();
        _ = await Assert.That(state.Ranges!.Routes.Length).IsEqualTo(6);
        UInt128 received = 0;
        foreach (var route in state.Ranges.Routes)
        {
            if (route.Owner == target.GroupId)
                received += route.End - route.Start;
        }

        _ = await Assert.That(received).IsEqualTo(RangeBoundaryCodec.EndOfSpace / 4U);
        Reject(state, begin with { ExpectedRevision = state.Revision });
        await History.VerifyCompletedAsync(state, token);
    }

    private static async Task<CatalogCheckpoint> CompleteAsync(CatalogCheckpoint state, RangeCatalogCommand command, bool pauseAfterReserve = false)
    {
        var change = command.Change!;
        var opened = Apply(state, command);
        var index = opened.Revision * 10;
        var barrier = new HandoffLogPosition(index, 4);
        var digest = change.IsTransfer
            ? new string('a', 64)
            : new RangeGeometryRecord(state.ClusterId, change, opened.Revision, RangeGeometryStep.Fence, barrier, barrier).FenceDigest();
        if (pauseAfterReserve)
            opened = Pause(opened, true);
        var committed = Apply(
            opened,
            new RangeCatalogCommand(RangeCatalogAction.Commit, opened.Revision, change, barrier, change.IsTransfer ? new HandoffLogPosition(index + 1, 4) : null, digest));
        _ = await Assert.That(committed.Ranges!.Routes.AsSpan().SequenceEqual(state.Ranges!.Routes.AsSpan())).IsTrue();
        var published = Apply(
            committed,
            new RangeCatalogCommand(RangeCatalogAction.Publish, committed.Revision, change, Decision: committed.Revision, Applied: new HandoffLogPosition(index + 2, 4)));
        _ = await Assert.That(Expansion(published).Completed).IsEqualTo(Expansion(state).Completed);
        _ = await Assert.That(Expansion(published).Split(published)).IsNull();
        _ = await Assert.That(Expansion(published).Transfer(published)).IsNull();
        if (change.IsSplitTransfer)
        {
            await History.VerifyResumptionAsync(committed, published, change);
            await History.VerifyEventsAsync(committed, published, change);
        }

        var release = new RangeCatalogCommand(RangeCatalogAction.Release, published.Revision, change, Decision: committed.Revision, Cleanup: new HandoffLogPosition(index + 3, 4));
        Reject(published, release with { Decision = committed.Revision - 1 });
        return Apply(published, release);
    }

    private static RangeExpansion Expansion(CatalogCheckpoint state) => state.Ranges!.Metadata.Expansion!;

    private static CatalogCheckpoint Pause(CatalogCheckpoint state, bool paused) => Apply(
        state,
        new RangeCatalogCommand(RangeCatalogAction.Policy, state.Revision, Policy: state.Ranges!.Metadata.Policy with { Paused = paused }));

    private static class History
    {
        internal static void RejectCheckpoint(CatalogCheckpoint state, RangeCatalogMetadata metadata)
        {
            var forged = state with { Ranges = state.Ranges! with { Metadata = metadata } };
            _ = NodeExceptionAssert.For<InvalidDataException>().Throws(forged, static item => item.Validate());
        }

        internal static RangeCatalogMetadata ReplaceLastPlan(RangeCatalogMetadata metadata)
        {
            var last = metadata.Decisions[^1];
            var forged = last with { Change = last.Change with { Plan = Id(205) } };
            return metadata with { Decisions = metadata.Decisions.SetItem(metadata.Decisions.Length - 1, forged) };
        }

        internal static async Task VerifyClearAsync(CatalogCheckpoint state, bool allowed)
        {
            _ = await Assert.That(NativeRangeAuthority.HasPendingChanges(state)).IsEqualTo(!allowed);
            _ = await Assert.That(NativeRangeAuthority.TryResolve(state, "default", "key", out var owner)).IsTrue();
            var direct = owner.Hint(state.ClusterId, 3);
            _ = await Assert.That(NativeRangeAuthority.Matches(state, "default", "key", in direct)).IsTrue();
            var clear = direct with { Range = direct.Range! with { ClearRevision = state.Revision } };
            _ = await Assert.That(NativeRangeAuthority.Matches(state, "default", "key", in clear)).IsEqualTo(allowed);
        }

        internal static async Task VerifyEventsAsync(CatalogCheckpoint committed, CatalogCheckpoint published, RangeChange change)
        {
            var log = new ClusterEventLog(committed.ClusterId, Guid.NewGuid(), TimeProvider.System);
            var cursor = log.Capture();
            ClusterCatalogEvents.Publish(log, committed.Revision, published);
            _ = await Assert.That(log.ReadNext(cursor, out var catalog)).IsEqualTo(ClusterEventLog.ReadStatus.Available);
            _ = await Assert.That(catalog!.Observation.Kind).IsEqualTo(EventKind.CatalogChanged);
            _ = await Assert.That(log.ReadNext(catalog.Cursor, out var split)).IsEqualTo(ClusterEventLog.ReadStatus.Available);
            _ = await Assert.That(split!.Observation.Kind).IsEqualTo(EventKind.RangeSplit);
            _ = await Assert.That(split.Observation.RangeId).IsEqualTo(change.Successors[0].Id);
            _ = await Assert.That(split.Observation.CatalogRevision).IsEqualTo(published.Revision);
            _ = await Assert.That(log.ReadNext(split.Cursor, out var moved)).IsEqualTo(ClusterEventLog.ReadStatus.Available);
            _ = await Assert.That(moved!.Observation.Kind).IsEqualTo(EventKind.OwnershipPublished);
            _ = await Assert.That(moved.Observation.RangeId).IsEqualTo(change.Destination.Id);
            _ = await Assert.That(moved.Observation.GroupId).IsEqualTo(change.Destination.Owner);
            _ = await Assert.That(moved.Observation.CatalogRevision).IsEqualTo(published.Revision);
            _ = await Assert.That(moved.Observation.OperationId).IsEqualTo(change.Attempt);
        }

        internal static async Task VerifyResumptionAsync(CatalogCheckpoint committed, CatalogCheckpoint published, RangeChange change)
        {
            var id = RangeHandoffProof.Identity(committed.ClusterId, change);
            var proof = RangeHandoffProof.Find(published, id)!;
            var position = proof.Barrier!.Value;
            var freeze = new RangeTransferRecord(id, position, RangeTransferStep.Freeze, position, 0, ReplicaTargetStageDigest.Empty);
            var seal = new RangeTransferRecord(id, proof.Ready!.Value, RangeTransferStep.Seal, position, 0, proof.Digest!, Seal: proof.Ready);
            var activated = RangeHandoffProgress.ParticipantStep(committed, id, null, seal) with { Position = proof.Applied!.Value };
            _ = await Assert.That(activated.Step).IsEqualTo(RangeTransferStep.Activate);
            _ = await Assert.That(RangeHandoffProgress.Next(committed, id, null, activated, null)).IsEqualTo(RangeHandoffProgress.Action.Publish);
            _ = await Assert.That(RangeHandoffProgress.Next(published, id, null, null, null)).IsEqualTo(RangeHandoffProgress.Action.Wait);
            var confirmed = RangeHandoffProgress.ParticipantStep(published, id, null, activated) with { Position = new HandoffLogPosition(proof.Applied.Value.Index + 1, 5) };
            _ = await Assert.That(confirmed.Step).IsEqualTo(RangeTransferStep.Publish);
            _ = await Assert.That(RangeHandoffProgress.Next(published, id, freeze, confirmed, null)).IsEqualTo(RangeHandoffProgress.Action.Retire);
            var widened = freeze with { Identity = id with { Start = id.Parent.Start } };
            _ = await Assert.That(RangeHandoffProgress.Next(published, id, widened, confirmed, null)).IsEqualTo(RangeHandoffProgress.Action.Wait);
            _ = await Assert.That(RangeHandoffProgress.Next(published, id, freeze, null, null)).IsEqualTo(RangeHandoffProgress.Action.Wait);
        }

        internal static async Task VerifyCompletedAsync(CatalogCheckpoint state, CancellationToken token)
        {
            var metadata = state.Ranges!.Metadata;
            var completed = Expansion(state);
            var declaration = state.Groups!.FindPlan(completed.Target)!;
            var declared = GroupCommands.Declaration(state, declaration)!.Operation!;
            var expansion = GroupCommands.Expansion(state, completed.Target)!.Operation!;
            _ = await Assert.That(declared.OperationId).IsEqualTo(expansion.OperationId);
            _ = await Assert.That(declared.OperationRef).IsNotEqualTo(expansion.OperationRef);
            var query = new PageQuery { OperationId = completed.Plan, OperationKind = OperationKind.Expansion };
            var operation = ClusterOperationReader.Read(state, query, token).Operations![0];
            _ = await Assert.That(operation.Status).IsEqualTo(OperationState.Completed);
            _ = await Assert.That(operation.TerminalRevision).IsEqualTo(completed.Completed);
            var view = new Snapshot(new Topology(), state, string.Empty, token).Expansion!;
            _ = await Assert.That(view.OperationId).IsEqualTo(completed.Plan);
            _ = await Assert.That(view.CompletedRevision).IsEqualTo(completed.Completed);
            _ = await Assert.That(view.IsBlocked).IsFalse();
            RejectCheckpoint(state, metadata with { Expansion = completed with { Completed = state.Revision - 1 } });
            RejectCheckpoint(state, metadata with { Expansion = completed with { Completed = 0 } });
            RejectCheckpoint(state, metadata with { Expansion = completed with { Accepted = metadata.Decisions[0].Reservation } });
            RejectCheckpoint(state, ReplaceLastPlan(metadata));

            // A later operation may legitimately retire a child of the completed expansion.
            var parent = state.Ranges.Routes[0];
            var cut = parent.Start + 1;
            var left = parent with { Id = Id(201), End = cut, Epoch = parent.Epoch + 1 };
            var right = parent with { Id = Id(202), Start = cut, Epoch = parent.Epoch + 1 };
            var later = new RangeChange(Id(203), Id(204), 1, 1, [parent], [left, right]);
            var after = await CompleteAsync(state, new RangeCatalogCommand(RangeCatalogAction.Reserve, state.Revision, later));
            _ = await Assert.That(Expansion(after)).IsEqualTo(completed);
            _ = await Assert.That(after.Ranges!.Routes[0]).IsEqualTo(left);
            RejectCheckpoint(after, after.Ranges.Metadata with { Expansion = completed with { Completed = after.Revision } });
        }
    }
}
