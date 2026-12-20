using System;
using System.Collections.Generic;
using System.IO;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.ProtocolModel;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Core;
using Squirix.Server.Node.Replication;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit.IO;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

public sealed partial class RangeHandoffElectionTests
{
    /// <summary>AR09–13, AR17. Move the left interval, then merge against the new map across a real RF3 election.</summary>
    /// <param name="abort">Abort after the barrier instead of committing the merge.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task MergeAfterColocationPreservesRetryHistory(bool abort, CancellationToken token)
    {
        const long issued = 1_800_000_000_000;
        const string deleted = "abc";
        const string expiring = "x{a}";
        const string resident = "a";
        var deadline = DateTimeOffset.FromUnixTimeMilliseconds(issued + 60_000).UtcDateTime;
        using var root = new TempDirectory("merge-groups");
        using var sourceDisk = new TempDirectory("merge-before");
        using var targetDisk = new TempDirectory("merge-after");
        await using var source = new Group(root, A);
        await using var owner = new Group(root, C);
        await source.OpenRecoveryGroupAsync(Left, sourceDisk, token);
        await owner.OpenRecoveryGroupAsync(Right, targetDisk, token);
        var leftFloor = new RangeRejectionFloor(Left.Start, Left.End, issued - 100);
        var rightFloor = new RangeRejectionFloor(Right.Start, Right.End, issued + 100);
        await source.SeedMergeFloorAsync(leftFloor, token);
        await owner.SeedMergeFloorAsync(rightFloor, token);
        var original = new RecoveryCache(-1);
        var local = new RecoveryCache(-1);
        var catalog = Create();
        var events = new List<RangeGeometryEvent>();
        var move = Move(130, Left, C);
        var transferred = move.Successors[0];
        var merged = new RangeRoute(Id(133), Left.Start, Right.End, C, transferred.Epoch + 1);
        var stale = new RangeChange(Id(134), Id(135), 1, 1, [Left, Right], [merged]);
        RejectReservation(stale);
        var plan = new GeometryPlan(move.Attempt, GeometryAction.Move, Span(Left), null, Span(transferred), null, 1, 1);
        var compare = await source.ConditionalThenDeleteAsync(deleted, original, true, token);
        await source.WriteMergeEntryAsync(Left, expiring, original, issued + 10, deadline, token);
        await owner.WriteMergeEntryAsync(Right, resident, local, issued + 200, null, token);
        var sender = new RangeParticipant(Cluster, A, () => catalog, original.Payload, static (_, _) => Task.CompletedTask);
        var actor = Participant();
        Recovered(source, (await sender.RestoreAsync(source.LeaderLog, source.Index, token))!);
        var prefix = await RestoreOwnerAsync();
        Recovered(owner, prefix);
        var retirement = await ColocateAsync();
        RejectReservation(stale);
        var routes = catalog.Ranges!.Routes;
        _ = await Assert.That(routes[0]).IsEqualTo(transferred);
        _ = await Assert.That(routes[1]).IsEqualTo(Right);
        var change = stale with { Parents = [routes[0], routes[1]] };
        RejectReservation(change with { SourceConfiguration = 2 });
        RejectReservation(change with { Parents = [transferred with { Epoch = Left.Epoch }, Right] });
        plan = new GeometryPlan(change.Attempt, GeometryAction.Merge, Span(routes[0]), Span(routes[1]), Span(merged), null, 1, 1);
        var grants = prefix.Image.Grants;
        var oldDisk = new RangeInstall(RangeGroupImage.Unpack(prefix.Image.Pack()), () => catalog, local.Payload);
        _ = await Assert.That(oldDisk.IsCurrent()).IsTrue();
        await CheckHistoryAsync();
        var priorOwnerPosition = prefix.Image.Applied;
        Decide(new(RangeCatalogAction.Reserve, catalog.Revision, change), GeometryStep.Reserve);
        var fence = new RangeGeometryRecord(Cluster, change, catalog.Revision, RangeGeometryStep.Fence, Next(), Next());
        await ApplyAsync(fence, GeometryStep.Fence);
        CheckServing(false);
        var before = owner.Term;
        await owner.IsolateAsync(token);
        var candidate = await Participant().RestoreAsync(owner.RecoveryCandidate, owner.Index, token);
        _ = await Assert.That(candidate!.ForkReplay().Geometry(change.Attempt)?.Barrier).IsEqualTo(fence.Barrier);
        _ = await Assert.That((await owner.RecoveryCandidate.AdvanceAppliedAsync(owner.Index, token)).Success).IsTrue();
        await owner.ReplaceAsync(token);
        _ = await Assert.That(owner.Term).IsGreaterThan(before);
        actor = Participant();
        prefix = await RestoreOwnerAsync();
        Recovered(owner, prefix);
        CheckServing(false);
        _ = await Assert.That(actor.Capture(owner.Index).IsEmpty).IsTrue();
        HandoffLogPosition decision;
        RangeGeometryRecord terminal;
        if (abort)
        {
            Decide(new(RangeCatalogAction.Abort, catalog.Revision, change), GeometryStep.Abort);
            decision = new(catalog.Revision, 1);
            terminal = fence with { Step = RangeGeometryStep.Abort, Position = Next(), Decision = decision };
            await ApplyAsync(terminal, GeometryStep.Unfreeze);
        }
        else
        {
            Decide(new(RangeCatalogAction.Commit, catalog.Revision, change, fence.Barrier, Digest: fence.FenceDigest()), GeometryStep.Decide);
            decision = new(catalog.Revision, 1);
            var apply = fence with { Step = RangeGeometryStep.Apply, Position = Next(), Decision = decision };
            await ApplyAsync(apply, GeometryStep.Activate);
            CheckServing(false);
            Decide(new(RangeCatalogAction.Publish, catalog.Revision, change, Decision: decision.Index, Applied: apply.Position), null);
            terminal = apply with { Step = RangeGeometryStep.Release, Position = Next(), Publication = new(catalog.Revision, 1) };
            // The source retirement and the new owner's fence can have identical Raft coordinates.
            // Use an actual earlier position in this owner's log, then vary only the attempt at the correct position.
            _ = await Assert.That(fence.Barrier.Follows(priorOwnerPosition)).IsTrue();
            _ = await Assert.That(actor.AuthorizesGeometry(terminal with { Barrier = priorOwnerPosition })).IsFalse();
            var staleAttempt = change with { Attempt = retirement.Identity.Attempt };
            _ = await Assert.That(actor.AuthorizesGeometry(terminal with { Change = staleAttempt })).IsFalse();
            await ApplyAsync(terminal, GeometryStep.Release);
        }

        Decide(new(RangeCatalogAction.Release, catalog.Revision, change, Decision: decision.Index, Cleanup: terminal.Position), GeometryStep.Finish);
        CheckServing(true);
        var log = owner.LeaderLog;
        log.BindRangeCapture(Cluster, actor.Capture);
        _ = await Assert.That(await log.CompactThroughAsync(owner.Index, token)).IsEqualTo(GroupCompactionOutcome.Compacted);
        var snapshot = await log.ReadRangeImageAsync(token);
        _ = await Assert.That(snapshot!.Applied).IsEqualTo(terminal.Position);
        _ = await Assert.That(oldDisk.IsCurrent()).IsFalse();
        _ = await Assert.That(new RangeInstall(snapshot, () => catalog, local.Payload).IsCurrent()).IsTrue();
        actor = Participant();
        prefix = await RestoreOwnerAsync();
        CheckServing(true);
        await CheckHistoryAsync();
        var expected = abort ? change.Parents : change.Successors;
        _ = await Assert.That(prefix.Image.Owned.AsSpan().SequenceEqual(expected.AsSpan())).IsTrue();
        _ = await Assert.That(catalog.Ranges!.Routes.AsSpan().SequenceEqual(expected.AsSpan())).IsTrue();
        _ = await Assert.That(actor.AuthorizesGeometry(terminal with { Position = Next() })).IsFalse();
        _ = await Assert.That(sender.Authorizes(retirement with { Position = new(source.Index + 1, source.Term) })).IsFalse();
        _ = await Assert.That(actor.Authorizes(retirement with { Position = Next() })).IsFalse();
        var staleCleanup = new RangeCatalogCommand(RangeCatalogAction.Release, catalog.Revision, move,
            Decision: decision.Index, Cleanup: terminal.Position);
        _ = await Assert.That(RangeDecisionLedger.Apply(catalog, staleCleanup, catalog.Revision + 1, 1).Revision).IsEqualTo(catalog.Revision);
        foreach (var span in expected)
            events.Add(new(events.Count + 1, GeometryStep.Serve, C, 1, Authority: Span(span), Term: owner.Term, Applied: owner.Index));
        GeometrySpan[] initial = [Span(Left), Span(Right)];
        _ = await Assert.That(RangeGeometryTrace.Replay(initial, events, events.Count, true)).IsTrue();
        events[^1] = events[^1] with { Authority = Span(abort ? merged : transferred) };
        _ = await Assert.That(RangeGeometryTrace.Replay(initial, events, events.Count, true)).IsFalse();

        static GeometrySpan Span(RangeRoute route) => new(route.Id, route.Start, route.End, route.Owner, route.Epoch);

        RangeParticipant Participant() => new(Cluster, C, () => catalog, local.Payload, static (_, _) => Task.CompletedTask);

        HandoffLogPosition Next() => new(owner.Index + 1, owner.Term);

        async Task<RangeServingPrefix> RestoreOwnerAsync() =>
            await actor.RestoreAsync(owner.LeaderLog, owner.Index, token) ?? throw new InvalidDataException("Missing merge prefix.");

        void CheckServing(bool serving)
        {
            if (prefix.Covers(Cluster, owner.Index, 1, owner.Term, "cache", expiring) != serving ||
                prefix.Covers(Cluster, owner.Index, 1, owner.Term, "cache", resident) != serving)
                throw new InvalidDataException("Merge exposed one or both intervals at the wrong boundary.");
        }

        void Recovered(Group group, RangeServingPrefix recovered)
        {
            events.Add(new(events.Count + 1, GeometryStep.Crash, recovered.Image.Group, 1));
            events.Add(new(events.Count + 1, GeometryStep.Recover, recovered.Image.Group, 1, Term: group.Term, Applied: group.Index,
                Recoverable: group.Authorized && recovered.Image.Applied == new HandoffLogPosition(group.Index, group.Term)));
        }

        void Decide(RangeCatalogCommand command, GeometryStep? step)
        {
            var next = RangeDecisionLedger.Apply(catalog, command, catalog.Revision + 1, 1);
            if (next.Revision != catalog.Revision + 1)
                throw new InvalidDataException($"Catalog declined {command.Action}.");
            catalog = CatalogCheckpointStore.DecodeRange(CatalogCheckpointStore.Pack(next));
            if (step.HasValue)
                events.Add(new(events.Count + 1, step.Value, RangeGeometryTrace.Catalog, 1, plan, Term: 1, Applied: catalog.Revision));
        }

        void RejectReservation(RangeChange proposal)
        {
            var command = new RangeCatalogCommand(RangeCatalogAction.Reserve, catalog.Revision, proposal);
            if (RangeDecisionLedger.Apply(catalog, command, catalog.Revision + 1, 1).Revision != catalog.Revision)
                throw new InvalidDataException("The catalog accepted stale or unproven colocation.");
        }

        async Task ApplyAsync(RangeGeometryRecord item, GeometryStep step)
        {
            _ = await Assert.That(actor.AuthorizesGeometry(item)).IsTrue();
            prefix = await owner.ApplySplitAsync(item, actor, token);
            events.Add(new(events.Count + 1, step, C, 1, plan, Term: prefix.Image.Applied.Term, Applied: prefix.Image.Applied.Index,
                Recoverable: step == GeometryStep.Activate));
        }

        async Task CheckHistoryAsync()
        {
            var image = prefix.Image;
            _ = await Assert.That(image.Floors.Length).IsEqualTo(2);
            _ = await Assert.That(image.Floors[0]).IsEqualTo(leftFloor);
            _ = await Assert.That(image.Floors[1]).IsEqualTo(rightFloor);
            _ = await Assert.That(image.Receipts.Length).IsEqualTo(5);
            _ = await Assert.That(image.Imports.Length).IsEqualTo(4);
            _ = await Assert.That(RangeGrantCheckpoint.Pack(C, image.Applied, image.Grants).AsSpan()
                .SequenceEqual(RangeGrantCheckpoint.Pack(C, image.Applied, grants))).IsTrue();
            _ = await Assert.That(local.Values.Count).IsEqualTo(2);
            _ = await Assert.That(local.GetEntryRaw(new CacheKey("cache", deleted), token)).IsNull();
            _ = await Assert.That(local.Values[new CacheKey("cache", expiring)].ExpiresUtc).IsEqualTo(deadline);
            _ = await Assert.That(local.Values[new CacheKey("cache", resident)].ExpiresUtc).IsNull();
            var now = DateTimeOffset.FromUnixTimeMilliseconds(issued + 500);
            var prior = Request(deleted, compare.OperationId);
            _ = await Assert.That(prior.LookupRange(image, now.AddMinutes(-1), out var saved)).IsEqualTo(GroupIdempotencyLookup.Found);
            _ = await Assert.That(ReplicaOutcomeCodec.DecodeApplied(saved.OutcomePayload)).IsTrue();
            _ = await Assert.That(Request(resident, compare.OperationId).LookupRange(image, now, out _)).IsEqualTo(GroupIdempotencyLookup.Mismatch);
            var newId = Guid.CreateVersion7(DateTimeOffset.FromUnixTimeMilliseconds(issued)).ToString("N");
            _ = await Assert.That(Request(expiring, newId).LookupRange(image, now, out _)).IsEqualTo(GroupIdempotencyLookup.Miss);
            _ = await Assert.That(Request(resident, newId).LookupRange(image, now, out _)).IsEqualTo(GroupIdempotencyLookup.Unresolved);

            ReplicaCommitRequestBase Request(string key, string id) =>
                new ReplicaStateCommitRequest<byte[]>(("cache", id, key), compare.OperationFingerprint.ToArray(), static value => value,
                    static (_, _, _, _) => throw new InvalidOperationException("A duplicate must not prepare a fresh write."));
        }

        async Task<RangeTransferRecord> ColocateAsync()
        {
            var identity = RangeHandoffProof.Identity(Cluster, move);
            Decide(new(RangeCatalogAction.Reserve, catalog.Revision, move), GeometryStep.Reserve);
            var freeze = await AppendAsync(source, sender, RangeHandoffProgress.ParticipantStep(catalog, identity, null, null), GeometryStep.Fence);
            await using var export = await sender.ExportAsync(freeze, token);
            var manifest = await RangeTransferChunks.SendAsync(freeze, export, export.Length, async (sequence, data, digest, _) =>
            {
                var chunk = new RangeTransferRecord(identity, default, RangeTransferStep.Chunk, freeze.Position, sequence, digest, data);
                await AppendAsync(owner, actor, chunk, null);
            }, token);
            var seal = await AppendAsync(owner, actor, new RangeTransferRecord(identity, default, RangeTransferStep.Seal,
                freeze.Position, manifest.Count, manifest.Digest), GeometryStep.Seal);
            Decide(RangeHandoffProgress.CatalogStep(catalog, identity, freeze, seal, manifest), GeometryStep.Decide);
            var activation = await AppendAsync(owner, actor,
                RangeHandoffProgress.ParticipantStep(catalog, identity, freeze, seal), GeometryStep.Activate);
            Decide(RangeHandoffProgress.CatalogStep(catalog, identity, freeze, activation, null), GeometryStep.Publish);
            var publish = await AppendAsync(owner, actor, RangeHandoffProgress.ParticipantStep(catalog, identity, freeze, activation), null);
            var retire = await AppendAsync(source, sender,
                RangeHandoffProgress.ParticipantStep(catalog, identity, freeze, publish), GeometryStep.Release);
            Decide(RangeHandoffProgress.CatalogStep(catalog, identity, retire, publish, null), GeometryStep.Finish);
            _ = await Assert.That(original.Values.Count).IsEqualTo(0);
            return retire;

            async Task<RangeTransferRecord> AppendAsync(Group group, RangeParticipant participant, RangeTransferRecord command, GeometryStep? step)
            {
                var position = new HandoffLogPosition(group.Index + 1, group.Term);
                var record = command with
                {
                    Position = position,
                    Freeze = command.Step == RangeTransferStep.Freeze ? position : command.Freeze,
                    Seal = command.Step == RangeTransferStep.Seal ? position : command.Seal,
                };
                _ = await Assert.That(participant.Authorizes(record)).IsTrue();
                await group.CommitRecoveryIntentAsync(record, token);
                var state = await participant.ApplyAsync(record, token);
                _ = await Assert.That((await group.LeaderLog.AdvanceAppliedAsync(position.Index, token)).Success).IsTrue();
                if (record.Group == C)
                    prefix = state;
                else if (step == GeometryStep.Release)
                {
                    // Cleanup transfers ownership and retries, not the ten unused units.
                    _ = await Assert.That(state.Image.Owned.Length).IsEqualTo(0);
                    _ = await Assert.That(state.Image.Receipts.Length).IsEqualTo(0);
                    _ = await Assert.That(state.Image.Grants[0].Effective).IsEqualTo(10);
                    _ = await Assert.That(RangeRetirementDriver.IsEmpty(state)).IsFalse();
                }
                if (step.HasValue)
                    events.Add(new(events.Count + 1, step.Value, record.Group, 1, plan, Term: position.Term, Applied: position.Index,
                        Recoverable: step is GeometryStep.Seal or GeometryStep.Activate));
                return state.ForkReplay().Latest(identity.Attempt)!;
            }
        }
    }

    private sealed partial class Group
    {
        internal async Task SeedMergeFloorAsync(RangeRejectionFloor floor, CancellationToken token)
        {
            foreach (IFollowerLog log in _logs)
            {
                var previous = await log.ReadRangeImageAsync(token) ?? throw new InvalidDataException("Missing initial retry interval.");
                var checkpoint = previous with { Applied = new(Index, Term), Floors = [floor] };
                log.BindRangeCapture(Cluster, _ => checkpoint.Pack());
                _ = await Assert.That(await log.CompactThroughAsync(Index, token)).IsEqualTo(GroupCompactionOutcome.Compacted);
            }
        }

        internal async Task WriteMergeEntryAsync(RangeRoute route, string key, RecoveryCache cache, long issued, DateTime? deadline, CancellationToken token)
        {
            var hash = RangePartitioner.Hash(key);
            if (!Authorized || route.Owner != _id || hash < route.Start || hash >= route.End)
                throw new InvalidDataException("A merge fixture wrote outside its ownership.");
            var value = new NodeCacheEntry<StoredValue>(StoredValue.FromText(key), (long)Index + 1, deadline);
            var time = DateTimeOffset.FromUnixTimeMilliseconds(issued);
            var operation = Guid.CreateVersion7(time).ToString("N");
            var record = new ReplicaLogRecord(Index + 1, Term, operation, "cache", ReplicaOperationFingerprints.Set(operation, "cache", key, value),
                GroupRecordKinds.UserMutation, "cache", Encoding.UTF8.GetBytes(key), ReplicaMutationKinds.Set,
                ReplicaCacheApplier.EncodeEntry(value), ReplicaOutcomeCodec.Applied, deadline?.Ticks ?? 0, time.UtcTicks, 0);
            await CommitAsync(new RangeMutationCodec(Cluster, route, 1).Encode(record), token);
            await cache.SetEntryAsync(operation, new CacheKey("cache", key), value.WithReplicaOrigin(new ReplicaEntryOrigin(_id, Index)),
                null, (true, null), token);
        }
    }
}
