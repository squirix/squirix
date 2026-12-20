using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit.IO;
using Squirix.Testing;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

public sealed partial class RangeHandoffElectionTests
{
    /// <summary>X09/X11/X24. An earlier fence and a quorum-sealed payload survive sibling cleanup and two elections.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task EarlierFenceProtectsRecoveryAfterSiblingRelease(CancellationToken token)
    {
        using var root = new TempDirectory("range-election-pins");
        await using var catalog = new Group(root, Metadata);
        await using var source = new Group(root, A);
        await using var target = new Group(root, B);
        await using var sibling = new Group(root, D);
        var groups = new Dictionary<Guid, Group> { [A] = source, [B] = target, [D] = sibling };
        await catalog.StartAsync(token);
        foreach (var group in groups.Values)
            await group.StartAsync(token);

        var right = Right with { Owner = A };
        var later = Move(60, right, D);
        var state = Create();
        state = state with { Ranges = state.Ranges! with { Routes = [Left, right] } };
        var projection = new ElectionProjection(state, catalog, source, target, sibling);
        var receipt = new GroupIdempotencyRecord("cache", "00000000000a70008000000000000000", "identity"u8.ToArray(),
            "removed"u8.ToArray(), GroupRecordKind.UserMutation, DateTime.UnixEpoch, DateTime.UnixEpoch, source.Index, source.Term)
        {
            RoutingKey = Convert.FromHexString(FirstBoundary().Key),
        };
        await source.SeedPinsAsync(new RangeGroupImage(Cluster, A, 1, new(source.Index, source.Term),
            [Left, right], [new(0, Left.End, -1), new(right.Start, right.End, -1)], [receipt], []), token);
        await target.SeedPinsAsync(new RangeGroupImage(Cluster, B, 1, new(target.Index, target.Term), [], [], [], []), token);
        // The only retained effect is a deletion receipt. There are no physical cache entries.
        var inventory = new NodeCache<SlotValue>(new FakeTimeProvider(), null, (null, true));
        var payload = new RangeTransferPayload(inventory.Inventory, null!, null!);
        var id = RangeHandoffProof.Identity(Cluster, First);
        var other = RangeHandoffProof.Identity(Cluster, later);
        var driver = new RangeHandoffDriver(new RangeBatchScheduler(new FakeTimeProvider(), 2), "a",
            new RangeHandoffDriver.Peers((group, attempt, _) => Task.FromResult(groups[group].Read(attempt)),
                AppendAsync, async (entry, ct) => state = await catalog.DecideAsync(state, entry.Range!, ct),
                async (freeze, ct) =>
                {
                    var exporter = Participant(A);
                    _ = await exporter.RestoreAsync(source.LeaderLog, source.Index, ct);
                    return await exporter.ExportAsync(freeze, ct);
                }));
        state = await catalog.DecideAsync(state, new(RangeCatalogAction.Reserve, state.Revision, First), token);
        state = await catalog.DecideAsync(state, new(RangeCatalogAction.Reserve, state.Revision, later), token);
        await AdvanceAsync(id);
        await AdvanceAsync(other);
        var earlier = source.Read(id)!;
        var second = source.Read(other)!;
        _ = await Assert.That(second.Freeze.Index).IsGreaterThan(earlier.Freeze.Index);

        await FinishAsync(other);
        var retired = source.Read(other)!;
        await source.IsolateAsync(token);
        await source.ReplaceAsync(token);
        await source.RejectLaggingVoteAsync(retired.Position, token);
        var pinned = await RestoreAsync(source, A);
        _ = await Assert.That(pinned.ForkReplay().Latest(other.Attempt)!.Step).IsEqualTo(RangeTransferStep.Retire);
        _ = await Assert.That(pinned.ForkReplay().Pins(earlier.Freeze.Index)).IsTrue();
        _ = await Assert.That(pinned.CanReconfigure(source.Index, 1)).IsFalse();
        _ = await Assert.That(() => pinned.ForkReplay().Reconfigure(source.Index + 1)).Throws<InvalidDataException>();
        var pending = Participant(A);
        _ = await pending.RestoreAsync(source.LeaderLog, source.Index, token);
        var next = new ReplicaVotingRecord(source.Index + 1, source.Term, ["a", "b", "c", "d"], new ReplicaVotingConfiguration(4, 7, 11));
        _ = await Assert.That(async () => await pending.AdvanceAsync(new(next.Index, next.Term), next, token)).Throws<InvalidDataException>();
        _ = await Assert.That(pending.Capture(next.Index).IsEmpty).IsTrue();
        _ = await Assert.That(await source.LeaderLog.CompactThroughAsync(source.Index, token)).IsEqualTo(GroupCompactionOutcome.NotReady);
        var retained = await source.LeaderLog.ReadEntriesAsync(earlier.Freeze.Index, 1, token);
        _ = await Assert.That(retained.Entries[0].PayloadSpan.SequenceEqual(earlier.Encode())).IsTrue();

        await AdvanceAsync(id);
        await AdvanceAsync(id);
        var seal = target.Read(id)!;
        _ = await Assert.That(seal.Step).IsEqualTo(RangeTransferStep.Seal);
        _ = await Assert.That(seal.Sequence).IsEqualTo(1);
        _ = await Assert.That(RangeHandoffProof.Find(state, id)!.Decision).IsGreaterThan(0UL);
        await target.IsolateAsync(token);
        await target.LeaderLog.DisposeAsync();
        await target.ReplaceAsync(token);
        _ = await Assert.That(target.Term).IsGreaterThan(seal.Position.Term);
        var sealedPrefix = await RestoreAsync(target, B);
        _ = await Assert.That(sealedPrefix.CanReconfigure(target.Index, 1)).IsFalse();
        _ = await Assert.That(await target.LeaderLog.CompactThroughAsync(target.Index, token)).IsEqualTo(GroupCompactionOutcome.NotReady);

        await AdvanceAsync(id);
        var activation = target.Read(id)!;
        _ = await Assert.That(activation.Step).IsEqualTo(RangeTransferStep.Activate);
        _ = await Assert.That(activation.Seal).IsEqualTo(seal.Position);
        _ = await Assert.That(activation.Position.Term).IsEqualTo(target.Term);
        var baseline = await target.LeaderLog.ReadRangeImageAsync(token);
        _ = await Assert.That(async () => await RangeParticipantStage.RecoverAsync(baseline, activation,
            async (index, ct) =>
            {
                var batch = await target.LeaderLog.ReadEntriesAsync(index, 1, ct);
                return index == seal.Position.Index - 1 ? batch with { Entries = [] } : batch;
            }, token)).Throws<InvalidDataException>();
        var restored = await RestoreAsync(target, B);
        _ = await Assert.That(restored.Image.Receipts.Length).IsEqualTo(1);
        _ = await Assert.That(restored.Image.Receipts[0].OutcomePayload.Span.SequenceEqual("removed"u8)).IsTrue();
        _ = await Assert.That(restored.Image.Owned.Length).IsEqualTo(0);
        await FinishAsync(id);
        var clean = await RestoreAsync(source, A);
        _ = await Assert.That(clean.CanReconfigure(source.Index, 1)).IsTrue();
        _ = await Assert.That(await source.LeaderLog.CompactThroughAsync(source.Index, token)).IsEqualTo(GroupCompactionOutcome.Compacted);
        var compacted = await RestoreAsync(source, A);
        _ = await Assert.That(compacted.Image.Owned.Length).IsEqualTo(0);
        _ = await Assert.That(compacted.ForkReplay().Latest(id.Attempt)!.Step).IsEqualTo(RangeTransferStep.Retire);
        var published = await RestoreAsync(target, B);
        _ = await Assert.That(published.Image.Owned[0]).IsEqualTo(First.Successors[0]);
        _ = await Assert.That(published.Image.Receipts[0].OutcomePayload.Span.SequenceEqual("removed"u8)).IsTrue();
        _ = await Assert.That(RangeHandoffWorker.Pending(state).Count).IsEqualTo(0);
        await projection.VerifyAsync(26, true);

        RangeParticipant Participant(Guid key) => new(Cluster, key, () => state, payload,
            static (_, _) => throw new InvalidOperationException("Unexpected physical activation on replay."));

        async Task<RangeServingPrefix> RestoreAsync(Group group, Guid key)
        {
            var participant = Participant(key);
            group.LeaderLog.BindRangeCapture(Cluster, participant.Capture);
            return await participant.RestoreAsync(group.LeaderLog, group.Index, token) ?? throw new InvalidDataException("Missing prefix.");
        }

        async Task FinishAsync(RangeTransferIdentity attempt)
        {
            for (int i = 0; i < 10; i++)
            {
                if (RangeHandoffProof.Find(state, attempt) is { Released: > 0 })
                    return;
                await AdvanceAsync(attempt);
            }

            throw new InvalidDataException("Transfer did not release its reservation.");
        }

        async Task AdvanceAsync(RangeTransferIdentity attempt)
        {
            foreach (var work in RangeHandoffWorker.Pending(state))
            {
                if (work.Identity == attempt && await driver.AdvanceAsync(state, [work], token))
                    return;
            }

            throw new InvalidDataException("No progress on a committed reservation.");
        }

        async Task<RangeTransferRecord> AppendAsync(RangeTransferRecord command, bool precopy, CancellationToken ct)
        {
            var group = groups[command.Group];
            var stamp = new HandoffLogPosition(group.Index + 1, group.Term);
            var record = command with
            {
                Position = stamp,
                Freeze = command.Step == RangeTransferStep.Freeze ? stamp : command.Freeze,
                Seal = command.Step == RangeTransferStep.Seal ? stamp : command.Seal,
            };
            if (!RangeHandoffProof.Matches(RangeHandoffProof.Find(state, record.Identity)!, record, true))
                throw new InvalidDataException("Missing committed catalog evidence.");
            await group.AppendAsync(record, ct);
            return record;
        }
    }

    private sealed partial class Group
    {
        internal IFollowerLog LeaderLog => _logs[_leader];

        internal async Task SeedPinsAsync(RangeGroupImage image, CancellationToken token)
        {
            var seed = image with { Grants = [new("cache", 1, 20, 2, 2, 0, [])] };
            foreach (IFollowerLog log in _logs)
            {
                log.BindRangeCapture(Cluster, index => index == seed.Applied.Index ? seed.Pack() : default);
                _ = await Assert.That(await log.CompactThroughAsync(Index, token)).IsEqualTo(GroupCompactionOutcome.Compacted);
            }
        }

        internal async Task RejectLaggingVoteAsync(HandoffLogPosition last, CancellationToken token)
        {
            var lagging = await _logs[0].GetStatusAsync(token);
            _ = await Assert.That(lagging.LastLogIndex).IsEqualTo(last.Index);
            _ = await Assert.That(lagging.LastLogTerm).IsEqualTo(last.Term);
            _ = await Assert.That(lagging.LastLogIndex).IsLessThan(Index);
            var vote = new ElectionVoteRequest(Members[0], Term + 1, lagging.LastLogIndex, lagging.LastLogTerm);
            _ = await Assert.That((await _logs[2].CheckPreVoteAsync(vote, token)).Granted).IsFalse();
        }
    }
}
