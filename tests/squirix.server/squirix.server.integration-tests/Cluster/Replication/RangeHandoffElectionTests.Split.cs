using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.ProtocolModel;
using Squirix.Server.Cluster.Dynamic;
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
    /// <summary>RF3 preserves the split barrier, receipts and both keys across a real election and snapshot restore.</summary>
    /// <param name="cut">Zero aborts before fencing, one aborts after fencing, two and three commit across an election.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(0)]
    [Arguments(1)]
    [Arguments(2)]
    [Arguments(3)]
    public async Task SplitAcrossOwnerElection(int cut, CancellationToken token)
    {
        using var root = new TempDirectory("split-range");
        using var disk = new TempDirectory("split-owner");
        await using var source = new Group(root, A);
        await source.OpenRecoveryGroupAsync(Left, disk, token);
        var catalog = Create();
        var cache = new RecoveryCache(-1);
        var participant = Owner();
        var events = new List<RangeGeometryEvent>();
        var lower = Left with { Id = Id(101), Epoch = 2, End = 1UL << 62 };
        var upper = Left with { Id = Id(102), Epoch = 2, Start = 1UL << 62 };
        var change = new RangeChange(Id(103), Id(104), 1, 1, [Left], [lower, upper]);
        var plan = new GeometryPlan(change.Attempt, GeometryAction.Split, Span(Left), null, Span(lower), Span(upper), 1, 1);
        const string first = "x{a}";
        const string second = "abc";
        await source.WriteRecoveryValueAsync(first, cache, token);
        await source.WriteRecoveryValueAsync(second, cache, token);
        var prefix = await RestoreAsync();
        Recovered(source, prefix);
        CheckCoverage(true);
        Decide(new(RangeCatalogAction.Reserve, catalog.Revision, change), GeometryStep.Reserve);
        var reservation = catalog.Revision;
        var fence = new RangeGeometryRecord(Cluster, change, reservation, RangeGeometryStep.Fence, Next(), Next());
        HandoffLogPosition barrier = default;
        if (cut > 0)
        {
            await ApplyAsync(fence, GeometryStep.Fence);
            barrier = fence.Position;
            await CheckPinnedAsync();
        }

        if (cut != 3)
            await ReplaceAsync();
        HandoffLogPosition decision;
        RangeGeometryRecord terminal;
        if (cut < 2)
        {
            Decide(new(RangeCatalogAction.Abort, catalog.Revision, change), GeometryStep.Abort);
            decision = new(catalog.Revision, 1);
            terminal = new(Cluster, change, reservation, RangeGeometryStep.Abort, Next(), barrier, decision);
            await ApplyAsync(terminal, GeometryStep.Unfreeze);
        }
        else
        {
            Decide(new(RangeCatalogAction.Commit, catalog.Revision, change, barrier, Digest: fence.FenceDigest()), GeometryStep.Decide);
            decision = new(catalog.Revision, 1);
            var apply = new RangeGeometryRecord(Cluster, change, reservation, RangeGeometryStep.Apply, Next(), barrier, decision);
            _ = await Assert.That(participant.AuthorizesGeometry(apply with { Barrier = barrier with { Term = barrier.Term + 1 } })).IsFalse();
            await ApplyAsync(apply, GeometryStep.Activate);
            await CheckPinnedAsync();
            if (cut == 3)
                await ReplaceAsync();
            Decide(new(RangeCatalogAction.Publish, catalog.Revision, change, Decision: decision.Index, Applied: apply.Position), null);
            terminal = new(Cluster, change, reservation, RangeGeometryStep.Release, Next(), barrier, decision, new(catalog.Revision, 1));
            await ApplyAsync(terminal, GeometryStep.Release);
        }

        Decide(new(RangeCatalogAction.Release, catalog.Revision, change, Decision: decision.Index, Cleanup: terminal.Position), GeometryStep.Finish);
        CheckCoverage(true);
        _ = await Assert.That(participant.AuthorizesGeometry(fence with { Position = Next(), Barrier = Next() })).IsFalse();
        var log = source.LeaderLog;
        log.BindRangeCapture(Cluster, participant.Capture);
        _ = await Assert.That(await log.CompactThroughAsync(source.Index, token)).IsEqualTo(GroupCompactionOutcome.Compacted);
        var image = await log.ReadRangeImageAsync(token);
        _ = await Assert.That(image!.Applied).IsEqualTo(terminal.Position);
        participant = Owner();
        prefix = await RestoreAsync();
        CheckCoverage(true);
        _ = await Assert.That(prefix.Image.Receipts.Length).IsEqualTo(2);
        _ = await Assert.That(prefix.ForkReplay().Geometry(change.Attempt)?.Step).IsEqualTo(terminal.Step);
        if (cut < 2)
        {
            _ = await Assert.That(prefix.Image.Owned.AsSpan().SequenceEqual(change.Parents.AsSpan())).IsTrue();
            Serve(source, Left);
        }
        else
        {
            _ = await Assert.That(prefix.Image.Owned.AsSpan().SequenceEqual(change.Successors.AsSpan())).IsTrue();
            Serve(source, lower);
            Serve(source, upper);
            if (cut == 3)
                await MoveLowerAsync();
        }

        GeometrySpan[] initial = [Span(Left), Span(Right)];
        _ = await Assert.That(RangeGeometryTrace.Replay(initial, events, events.Count, true)).IsTrue();
        int at = events.FindIndex(item => item.Step == GeometryStep.Finish);
        events[at] = events[at] with { Plan = events[at].Plan! with { Parent = Span(lower) } };
        _ = await Assert.That(RangeGeometryTrace.Replay(initial, events, events.Count, true)).IsFalse();

        static GeometrySpan Span(RangeRoute route) => new(route.Id, route.Start, route.End, route.Owner, route.Epoch);

        RangeParticipant Owner() => new(Cluster, A, () => catalog, cache.Payload, static (_, _) => Task.CompletedTask);

        HandoffLogPosition Next() => new(source.Index + 1, source.Term);

        async Task<RangeServingPrefix> RestoreAsync() =>
            await participant.RestoreAsync(source.LeaderLog, source.Index, token) ?? throw new InvalidDataException("Missing split owner.");

        void CheckCoverage(bool expected)
        {
            if (prefix.Covers(Cluster, source.Index, 1, source.Term, "cache", first) != expected ||
                prefix.Covers(Cluster, source.Index, 1, source.Term, "cache", second) != expected)
                throw new InvalidDataException("Split exposed an incomplete or fenced interval.");
        }

        async Task CheckPinnedAsync()
        {
            CheckCoverage(false);
            // The replacement needs both halves physically, without authority to serve either.
            source.LeaderLog.BindRangeCapture(Cluster, participant.CaptureForTransfer);
            _ = await Assert.That(await source.LeaderLog.CompactThroughAsync(source.Index, token)).IsEqualTo(GroupCompactionOutcome.NotReady);
            var capture = await source.LeaderLog.CaptureSnapshotAsync(token);
            _ = await Assert.That(capture.Outcome).IsEqualTo(GroupSnapshotCaptureOutcome.Captured);
            var install = Owner().ValidateInstall(capture.Snapshot);
            _ = await Assert.That(install).IsNotNull();
            var restored = new RangeServingPrefix(RangeGroupImage.ReadBaseline(capture.Snapshot.RangeImage));
            foreach (var name in new[] { first, second })
            {
                var key = new CacheKey("cache", name);
                _ = await Assert.That(install!.Covers(key, cache.Values[key].ReplicaOrigin)).IsTrue();
                _ = await Assert.That(restored.Covers(Cluster, source.Index, 1, source.Term, "cache", name)).IsFalse();
            }

            _ = await Assert.That(restored.CanReconfigure(source.Index, 1)).IsFalse();
        }

        async Task ReplaceAsync()
        {
            var term = source.Term;
            await source.IsolateAsync(token);
            var candidate = await Owner().RestoreAsync(source.RecoveryCandidate, source.Index, token);
            _ = await Assert.That(candidate!.Image.Applied).IsEqualTo(prefix.Image.Applied);
            _ = await Assert.That(candidate.ForkReplay().Geometry(change.Attempt)?.Step)
                .IsEqualTo(prefix.ForkReplay().Geometry(change.Attempt)?.Step);
            _ = await Assert.That((await source.RecoveryCandidate.AdvanceAppliedAsync(source.Index, token)).Success).IsTrue();
            await source.ReplaceAsync(token);
            _ = await Assert.That(source.Term).IsGreaterThan(term);
            participant = Owner();
            prefix = await RestoreAsync();
            Recovered(source, prefix);
            CheckCoverage(cut == 0);
            _ = await Assert.That(prefix.Image.Receipts.Length).IsEqualTo(2);
            if (cut > 0)
                await CheckPinnedAsync();
        }

        void Recovered(Group group, RangeServingPrefix state)
        {
            events.Add(new(events.Count + 1, GeometryStep.Crash, state.Image.Group, 1));
            events.Add(new(events.Count + 1, GeometryStep.Recover, state.Image.Group, 1, Term: group.Term, Applied: group.Index,
                Recoverable: group.Authorized && state.Image.Applied == new HandoffLogPosition(group.Index, group.Term)));
        }

        void Serve(Group group, RangeRoute route) =>
            events.Add(new(events.Count + 1, GeometryStep.Serve, route.Owner, 1, Authority: Span(route), Term: group.Term, Applied: group.Index));

        void Decide(RangeCatalogCommand command, GeometryStep? step)
        {
            var next = RangeDecisionLedger.Apply(catalog, command, catalog.Revision + 1, 1);
            if (next.Revision != catalog.Revision + 1)
                throw new InvalidDataException($"Catalog declined {command.Action}.");
            catalog = CatalogCheckpointStore.DecodeRange(CatalogCheckpointStore.Pack(next));
            if (step.HasValue)
                events.Add(new(events.Count + 1, step.Value, RangeGeometryTrace.Catalog, 1, plan, Term: 1, Applied: catalog.Revision));
        }

        async Task ApplyAsync(RangeGeometryRecord item, GeometryStep step)
        {
            _ = await Assert.That(participant.AuthorizesGeometry(item)).IsTrue();
            prefix = await source.ApplySplitAsync(item, participant, token);
            events.Add(new(events.Count + 1, step, A, 1, plan, Term: prefix.Image.Applied.Term, Applied: prefix.Image.Applied.Index,
                Recoverable: step == GeometryStep.Activate));
        }

        async Task MoveLowerAsync()
        {
            using var targetDisk = new TempDirectory("split-child");
            await using var target = new Group(root, C);
            await target.OpenRecoveryGroupAsync(Right, targetDisk, token);
            var destination = new RecoveryCache(-1);
            var recipient = new RangeParticipant(Cluster, C, () => catalog, destination.Payload, static (_, _) => Task.CompletedTask);
            var initial = await recipient.RestoreAsync(target.LeaderLog, target.Index, token);
            Recovered(target, initial!);
            var move = Move(110, lower, C);
            plan = new GeometryPlan(move.Attempt, GeometryAction.Move, Span(lower), null, Span(move.Successors[0]), null, 1, 1);
            var identity = RangeHandoffProof.Identity(Cluster, move);
            Decide(new(RangeCatalogAction.Reserve, catalog.Revision, move), GeometryStep.Reserve);
            var freeze = await AppendAsync(source, participant, RangeHandoffProgress.ParticipantStep(catalog, identity, null, null), GeometryStep.Fence);
            _ = await Assert.That(prefix.Covers(Cluster, source.Index, 1, source.Term, "cache", first)).IsFalse();
            _ = await Assert.That(prefix.Covers(Cluster, source.Index, 1, source.Term, "cache", second)).IsTrue();
            Serve(source, upper);
            await using var export = await participant.ExportAsync(freeze, token);
            var manifest = await RangeTransferChunks.SendAsync(freeze, export, export.Length, async (sequence, data, digest, _) =>
            {
                var chunk = new RangeTransferRecord(identity, default, RangeTransferStep.Chunk, freeze.Position, sequence, digest, data);
                await AppendAsync(target, recipient, chunk, null);
            }, token);
            var seal = await AppendAsync(target, recipient, new RangeTransferRecord(identity, default, RangeTransferStep.Seal,
                freeze.Position, manifest.Count, manifest.Digest), GeometryStep.Seal);
            Decide(RangeHandoffProgress.CatalogStep(catalog, identity, freeze, seal, manifest), GeometryStep.Decide);
            var activate = await AppendAsync(target, recipient,
                RangeHandoffProgress.ParticipantStep(catalog, identity, freeze, seal), GeometryStep.Activate);
            Decide(RangeHandoffProgress.CatalogStep(catalog, identity, freeze, activate, null), GeometryStep.Publish);
            var publish = await AppendAsync(target, recipient, RangeHandoffProgress.ParticipantStep(catalog, identity, freeze, activate), null);
            var retire = await AppendAsync(source, participant,
                RangeHandoffProgress.ParticipantStep(catalog, identity, freeze, publish), GeometryStep.Release);
            Decide(RangeHandoffProgress.CatalogStep(catalog, identity, retire, publish, null), GeometryStep.Finish);
            Serve(source, upper);
            _ = await Assert.That(prefix.Covers(Cluster, source.Index, 1, source.Term, "cache", second)).IsTrue();
            _ = await Assert.That(prefix.Covers(Cluster, source.Index, 1, source.Term, "cache", first)).IsFalse();
            _ = await Assert.That(cache.Values.Count).IsEqualTo(1);
            _ = await Assert.That(cache.Values.ContainsKey(new CacheKey("cache", second))).IsTrue();
            _ = await Assert.That(destination.Values.Count).IsEqualTo(1);
            _ = await Assert.That(destination.Values.ContainsKey(new CacheKey("cache", first))).IsTrue();
            _ = await Assert.That(catalog.Ranges!.Routes[0]).IsEqualTo(move.Successors[0]);
            _ = await Assert.That(catalog.Ranges!.Routes[1]).IsEqualTo(upper);

            async Task<RangeTransferRecord> AppendAsync(Group group, RangeParticipant actor, RangeTransferRecord command, GeometryStep? step)
            {
                var position = new HandoffLogPosition(group.Index + 1, group.Term);
                var record = command with
                {
                    Position = position,
                    Freeze = command.Step == RangeTransferStep.Freeze ? position : command.Freeze,
                    Seal = command.Step == RangeTransferStep.Seal ? position : command.Seal,
                };
                _ = await Assert.That(actor.Authorizes(record)).IsTrue();
                await group.CommitRecoveryIntentAsync(record, token);
                var state = await actor.ApplyAsync(record, token);
                _ = await Assert.That((await group.LeaderLog.AdvanceAppliedAsync(position.Index, token)).Success).IsTrue();
                if (record.Group == A)
                    prefix = state;
                if (step.HasValue)
                    events.Add(new(events.Count + 1, step.Value, record.Group, 1, plan, Term: position.Term, Applied: position.Index,
                        Recoverable: step is GeometryStep.Seal or GeometryStep.Activate));
                return state.ForkReplay().Latest(identity.Attempt)!;
            }
        }
    }

    private sealed partial class Group
    {
        internal async Task<RangeServingPrefix> ApplySplitAsync(RangeGeometryRecord item, RangeParticipant actor, CancellationToken token)
        {
            if (!Authorized || item.Group != _id || item.Position != new HandoffLogPosition(Index + 1, Term))
                throw new InvalidDataException("Stale split owner.");
            var entry = new FollowerLogEntry(Index + 1, Term, item.Encode());
            var request = new FollowerLogAppendRequest(Members[_leader], Term, Index, _lastTerm, Index, new[] { entry });
            for (int i = _leader; i < _logs.Length; i++)
            {
                if (!(await _logs[i].AppendAsync(request, token)).Success)
                    throw new InvalidDataException("Split replication refused.");
            }

            for (int i = _leader; i < _logs.Length; i++)
            {
                if (!(await _logs[i].AdvanceCommitAsync(entry.LogIndex, token)).Success)
                    throw new InvalidDataException("Split commit refused.");
            }

            Index = entry.LogIndex;
            _lastTerm = Term;
            var batch = await LeaderLog.ReadEntriesAsync(Index, 1, token);
            if (batch.CommitIndex != Index || batch.Entries.Count != 1)
                throw new InvalidDataException("Missing committed split.");
            var applied = actor.ApplyGeometry(RangeGeometryRecord.Decode(batch.Entries[0].PayloadSpan));
            if (!(await LeaderLog.AdvanceAppliedAsync(Index, token)).Success)
                throw new InvalidDataException("Split application refused.");
            return applied;
        }
    }
}
