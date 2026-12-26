using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Core;
using Squirix.Server.Node.App;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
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
    public async Task EarlierFenceSurvivesSiblingRelease(CancellationToken token)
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
        var later = Fixture.Move(60, right, D);
        var state = Fixture.Create();
        state = state with { Ranges = state.Ranges! with { Routes = [Left, right] } };
        var projection = new ElectionProjection(state, catalog, source, target, sibling);
        var receipt = new GroupIdempotencyRecord(
            "cache",
            "00000000000a70008000000000000000",
            System.Text.Encoding.UTF8.GetBytes("identity"),
            System.Text.Encoding.UTF8.GetBytes("removed"),
            GroupRecordKind.UserMutation,
            DateTime.UnixEpoch,
            DateTime.UnixEpoch,
            source.Index,
            source.Term)
        {
            RoutingKey = Convert.FromHexString(FirstBoundary().Key),
        };
        await source.SeedPinsAsync(
            new RangeGroupImage(
                Cluster,
                A,
                1,
                new HandoffLogPosition(source.Index, source.Term),
                [Left, right],
                [new RangeRejectionFloor(0, Left.End, -1), new RangeRejectionFloor(right.Start, right.End, -1)],
                [receipt],
                []),
            token);
        await target.SeedPinsAsync(new RangeGroupImage(Cluster, B, 1, new HandoffLogPosition(target.Index, target.Term), [], [], [], []), token);
        await new PinRecovery(groups, catalog, state, later, token).RunAsync(projection);
    }

    private sealed class PinRecovery
    {
        private readonly IReadOnlyDictionary<Guid, Group> _groups;
        private readonly Group _catalog;
        private readonly RangeChange _later;
        private readonly CancellationToken _token;
        private readonly Group _source;
        private readonly Group _target;
        private readonly RangeTransferPayload _payload;
        private readonly RangeTransferIdentity _id;
        private readonly RangeTransferIdentity _other;
        private readonly RangeHandoffDriver _driver;
        private CatalogCheckpoint _state;

        internal PinRecovery(IReadOnlyDictionary<Guid, Group> groups, Group catalog, CatalogCheckpoint state, RangeChange later, CancellationToken token)
        {
            _groups = groups;
            _catalog = catalog;
            _state = state;
            _later = later;
            _token = token;
            _source = _groups[A];
            _target = _groups[B];

            // The only retained effect is a deletion receipt. There are no physical cache entries.
            var inventory = new NodeCache<SlotValue>(new FakeTimeProvider(), null, (null, true));
            var empty = new EmptyInventory();
            _payload = new RangeTransferPayload(inventory.RangeKeys(), empty, empty);
            _id = RangeHandoffProof.Identity(Cluster, First);
            _other = RangeHandoffProof.Identity(Cluster, _later);
            _driver = new RangeHandoffDriver(
                new RangeBatchScheduler(new FakeTimeProvider(), 2),
                "a",
                new RangeHandoffDriver.Peers(
                    (group, attempt, _) => Task.FromResult(_groups[group].Read(attempt)),
                    AppendAsync,
                    async (entry, ct) => _state = await _catalog.DecideAsync(_state, entry.Range!, ct),
                    async (freeze, ct) =>
                    {
                        var exporter = Participant(A);
                        _ = await exporter.RestoreAsync(_source.LeaderLog, _source.Index, ct);
                        return await exporter.ExportAsync(freeze, ct);
                    }));
        }

        internal async Task RunAsync(ElectionProjection projection)
        {
            _state = await _catalog.DecideAsync(_state, new RangeCatalogCommand(RangeCatalogAction.Reserve, _state.Revision, First), _token);
            _state = await _catalog.DecideAsync(_state, new RangeCatalogCommand(RangeCatalogAction.Reserve, _state.Revision, _later), _token);
            await AdvanceAsync(_id);
            await AdvanceAsync(_other);
            var earlier = _source.Read(_id)!;
            var second = _source.Read(_other)!;
            _ = await Assert.That(second.Freeze.Index).IsGreaterThan(earlier.Freeze.Index);

            await FinishAsync(_other);
            var retired = _source.Read(_other)!;
            await _source.IsolateAsync(_token);
            await _source.ReplaceAsync(_token);
            await _source.RejectLaggingVoteAsync(retired.Position, _token);
            var pinned = await RestoreAsync(_source, A);
            _ = await Assert.That(pinned.ForkReplay().Latest(_other.Attempt)!.Step).IsEqualTo(RangeTransferStep.Retire);
            _ = await Assert.That(pinned.ForkReplay().Pins(earlier.Freeze.Index)).IsTrue();
            _ = await Assert.That(pinned.CanReconfigure(_source.Index, 1)).IsFalse();
            _ = NodeExceptionAssert.For<InvalidDataException>().Throws((pinned, Source: _source), static pair => pair.pinned.ForkReplay().Reconfigure(pair.Source.Index + 1));
            var pending = Participant(A);
            _ = await pending.RestoreAsync(_source.LeaderLog, _source.Index, _token);
            var next = new ReplicaVotingRecord(_source.Index + 1, _source.Term, ["a", "b", "c", "d"], new ReplicaVotingConfiguration(4, 7, 11));
            try
            {
                _ = await pending.AdvanceAsync(new HandoffLogPosition(next.Index, next.Term), next, _token);
                Assert.Fail("A pending freeze must reject the voting change.");
            }
            catch (InvalidDataException error)
            {
                _ = await Assert.That(error).IsTypeOf<InvalidDataException>();
            }

            _ = await Assert.That(pending.Capture(next.Index).IsEmpty).IsTrue();
            _ = await Assert.That(await _source.LeaderLog.CompactThroughAsync(_source.Index, _token)).IsEqualTo(GroupCompactionOutcome.NotReady);
            var retained = await _source.LeaderLog.ReadEntriesAsync(earlier.Freeze.Index, 1, _token);
            _ = await Assert.That(retained.Entries[0].PayloadSpan.SequenceEqual(earlier.Encode())).IsTrue();
            await ReopenTargetAsync();
            await VerifyRetentionAsync(projection);
        }

        private async Task ReopenTargetAsync()
        {
            await AdvanceAsync(_id);
            await AdvanceAsync(_id);
            var seal = _target.Read(_id)!;
            _ = await Assert.That(seal.Step).IsEqualTo(RangeTransferStep.Seal);
            _ = await Assert.That(seal.Sequence).IsEqualTo(1);
            _ = await Assert.That(RangeHandoffProof.Find(_state, _id)!.Decision).IsGreaterThan(0UL);
            await _target.IsolateAsync(_token);
            await _target.LeaderLog.DisposeAsync();
            await _target.ReplaceAsync(_token);
            _ = await Assert.That(_target.Term).IsGreaterThan(seal.Position.Term);
            var sealedPrefix = await RestoreAsync(_target, B);
            _ = await Assert.That(sealedPrefix.CanReconfigure(_target.Index, 1)).IsFalse();
            _ = await Assert.That(await _target.LeaderLog.CompactThroughAsync(_target.Index, _token)).IsEqualTo(GroupCompactionOutcome.NotReady);

            await AdvanceAsync(_id);
            var activation = _target.Read(_id)!;
            _ = await Assert.That(activation.Step).IsEqualTo(RangeTransferStep.Activate);
            _ = await Assert.That(activation.Seal).IsEqualTo(seal.Position);
            _ = await Assert.That(activation.Position.Term).IsEqualTo(_target.Term);
            var baseline = await _target.LeaderLog.ReadRangeImageAsync(_token);
            try
            {
                _ = await RangeParticipantStage.RecoverAsync(
                    baseline,
                    activation,
                    async (index, ct) =>
                    {
                        var batch = await _target.LeaderLog.ReadEntriesAsync(index, 1, ct);
                        return index == seal.Position.Index - 1 ? batch with { Entries = [] } : batch;
                    },
                    _token);
                Assert.Fail("A missing committed chunk must prevent recovery.");
            }
            catch (InvalidDataException error)
            {
                _ = await Assert.That(error).IsTypeOf<InvalidDataException>();
            }

            var restored = await RestoreAsync(_target, B);
            _ = await Assert.That(restored.Image.Receipts.Length).IsEqualTo(1);
            _ = await Assert.That(restored.Image.Receipts[0].OutcomePayload.Span.SequenceEqual("removed"u8)).IsTrue();
            _ = await Assert.That(restored.Image.Owned.Length).IsEqualTo(0);
        }

        private async Task VerifyRetentionAsync(ElectionProjection projection)
        {
            await FinishAsync(_id);
            var clean = await RestoreAsync(_source, A);
            _ = await Assert.That(clean.CanReconfigure(_source.Index, 1)).IsTrue();
            _ = await Assert.That(await _source.LeaderLog.CompactThroughAsync(_source.Index, _token)).IsEqualTo(GroupCompactionOutcome.Compacted);
            var compacted = await RestoreAsync(_source, A);
            _ = await Assert.That(compacted.Image.Owned.Length).IsEqualTo(0);
            _ = await Assert.That(compacted.ForkReplay().Latest(_id.Attempt)!.Step).IsEqualTo(RangeTransferStep.Retire);
            var published = await RestoreAsync(_target, B);
            _ = await Assert.That(published.Image.Owned[0]).IsEqualTo(First.Successors[0]);
            _ = await Assert.That(published.Image.Receipts[0].OutcomePayload.Span.SequenceEqual("removed"u8)).IsTrue();
            _ = await Assert.That(RangeHandoffWorker.Pending(_state).Count).IsEqualTo(0);
            await projection.VerifyAsync(26, true);
        }

        private RangeParticipant Participant(Guid key)
        {
            return new RangeParticipant(
            Cluster,
            key,
            () => _state,
            _payload,
            static (_, _) => throw new InvalidOperationException("Unexpected physical activation on replay."));
        }

        private async Task<RangeServingPrefix> RestoreAsync(Group group, Guid key)
        {
            var participant = Participant(key);
            group.LeaderLog.BindRangeCapture(Cluster, participant.Capture);
            return await participant.RestoreAsync(group.LeaderLog, group.Index, _token) ?? Utils.ThrowHelper.Throw<RangeServingPrefix>(new InvalidDataException("Missing prefix."));
        }

        private async Task FinishAsync(RangeTransferIdentity attempt)
        {
            for (var i = 0; i < 10; i++)
            {
                if (RangeHandoffProof.Find(_state, attempt) is { Released: > 0 })
                    return;
                await AdvanceAsync(attempt);
            }

            throw new InvalidDataException("Transfer did not release its reservation.");
        }

        private async Task AdvanceAsync(RangeTransferIdentity attempt)
        {
            foreach (var work in RangeHandoffWorker.Pending(_state))
            {
                if (work.Identity == attempt && await _driver.AdvanceAsync(_state, [work], _token))
                    return;
            }

            throw new InvalidDataException("No progress on a committed reservation.");
        }

        private async Task<RangeTransferRecord> AppendAsync(RangeTransferRecord command, bool precopy, CancellationToken ct)
        {
            _ = precopy;
            var group = _groups[command.Group];
            var stamp = new HandoffLogPosition(group.Index + 1, group.Term);
            var record = command with
            {
                Position = stamp,
                Freeze = command.Step == RangeTransferStep.Freeze ? stamp : command.Freeze,
                Seal = command.Step == RangeTransferStep.Seal ? stamp : command.Seal,
            };
            if (!RangeHandoffProof.Matches(RangeHandoffProof.Find(_state, record.Identity)!, record, true))
                throw new InvalidDataException("Missing committed catalog evidence.");
            await group.AppendAsync(record, ct);
            return record;
        }
    }

    private sealed class EmptyInventory : ICacheRawReader<StoredValue>, IReplicaCacheMutations<StoredValue>
    {
        public NodeCacheEntry<StoredValue>? GetEntryRaw(CacheKey key, CancellationToken cancellationToken) =>
            throw new InvalidOperationException("Receipt replay must not read physical entries.");

        public ValueTask<bool> RemoveAsync(
            string operationId,
            CacheKey cacheKey,
            bool replicaApply,
            CancellationToken cancellationToken,
            object? scope = null,
            ReplicaEntryOrigin retiredThrough = default) =>
            throw new InvalidOperationException("Receipt replay must not remove physical entries.");

        public ValueTask SetEntryAsync(
            string operationId,
            CacheKey cacheKey,
            NodeCacheEntry<StoredValue> entry,
            int? encodedLength,
            (bool ReplicaApply, object? Scope) mutation,
            CancellationToken cancellationToken) =>
            throw new InvalidOperationException("Receipt replay must not write physical entries.");
    }

    private sealed partial class Group
    {
        internal IFollowerLog LeaderLog => Logs[Leader];

        internal async Task SeedPinsAsync(RangeGroupImage image, CancellationToken token)
        {
            var seed = image with { Grants = [new RangeGrantState("cache", 1, 20, 2, 2, 0, [])] };

            foreach (IFollowerLog log in Logs)
            {
                log.BindRangeCapture(Cluster, Capture);
                _ = await Assert.That(await log.CompactThroughAsync(Index, token)).IsEqualTo(GroupCompactionOutcome.Compacted);
            }

            return;

            ReadOnlyMemory<byte> Capture(ulong index)
            {
                return index == seed.Applied.Index ? seed.Pack() : default;
            }
        }

        internal async Task RejectLaggingVoteAsync(HandoffLogPosition last, CancellationToken token)
        {
            var lagging = await Logs[0].GetStatusAsync(token);
            _ = await Assert.That(lagging.LastLogIndex).IsEqualTo(last.Index);
            _ = await Assert.That(lagging.LastLogTerm).IsEqualTo(last.Term);
            _ = await Assert.That(lagging.LastLogIndex).IsLessThan(Index);
            var vote = new ElectionVoteRequest(Members[0], Term + 1, lagging.LastLogIndex, lagging.LastLogTerm);
            _ = await Assert.That((await Logs[2].CheckPreVoteAsync(vote, token)).Granted).IsFalse();
        }
    }
}
