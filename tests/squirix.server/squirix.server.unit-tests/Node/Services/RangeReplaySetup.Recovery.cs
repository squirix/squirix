using System;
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
using Squirix.Server.TestKit.Logging;
using Squirix.Server.TestKit.Replication;
using Squirix.Server.UnitTests.Support;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using static Squirix.Server.UnitTests.Node.Services.RangeMutationSetup;
using static Squirix.Server.UnitTests.Node.Services.RangeParticipantSetup;
using static Squirix.Server.UnitTests.Node.Services.ReplicaOwnerTestKit;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Prepares interrupted range installs and verifies replayed outcomes.</summary>
internal static partial class RangeReplaySetup
{
    internal static async Task<byte[]> ExportValuesAsync(CancellationToken token, int padding = 0, bool includeTail = false)
    {
        using var data = new TempDirectory("range-export-cache");
        await using var journal = await StallableJournal.CreateAsync(data, false, token);
        var harness = new FusedWriteHarness(data, journal);
        var inventory = new NodeCache<SlotValue>(harness.Clock, null, (null, true));
        var payload = new RangeTransferPayload(inventory.RangeKeys(), harness.Physical.RawReader, harness.Cache);
        var receipt = new GroupIdempotencyRecord(
            "cache",
            "00000000000a70008000000000000000",
            System.Text.Encoding.UTF8.GetBytes("identity"),
            System.Text.Encoding.UTF8.GetBytes("gone"),
            GroupRecordKind.UserMutation,
            DateTime.UnixEpoch,
            DateTime.UnixEpoch,
            1,
            1)
        { RoutingKey = System.Text.Encoding.UTF8.GetBytes("gone") };
        var image = Image(Source) with { Applied = Cut, History = [Freeze.Encode()], Receipts = [receipt] };
        var status = new FollowerLogStatus(
            Source.StorageId,
            default,
            1,
            2,
            "b",
            2,
            2,
            2,
            2,
            FollowerLogReadiness.Ready,
            GroupMemberState.Complete)
        {
            VotingConfiguration = new ReplicaVotingRecord(1, 1, ["a", "b", "c"], new ReplicaVotingConfiguration(3, 7, 7)),
        };
        var pin = new RangeBatchPin(image, status, Cut, true, false);
        foreach (var name in Recovery.ExportNames(includeTail))
        {
            var entry = new NodeCacheEntry<StoredValue>(StoredValue.FromText(name + new string('x', padding)), string.Equals(name, "first", StringComparison.Ordinal) ? 11 : 12)
                .WithReplicaOrigin(new ReplicaEntryOrigin(Source.GroupId, 1));
            inventory.Set(new SlotKey("cache", name), new SlotEntry<SlotValue>(SlotValue.FromText(name)), token);
            await harness.Cache.SetEntryAsync(NewOperationId(), new CacheKey("cache", name), entry, null, (true, null), token);
        }

        await using var stream = new MemoryStream();
        _ = await payload.ExportAsync(Freeze, () => pin, stream, token);
        return stream.ToArray();
    }

    internal static async Task VerifyImportedOutcomeAsync(RangeGroupImage image)
    {
        _ = await Assert.That(image.Receipts.Length).IsEqualTo(1);
        _ = await Assert.That(image.Imports.Length).IsEqualTo(1);
        _ = await Assert.That(image.Imports[0].Activation).IsEqualTo(new HandoffLogPosition(4, 2));
        var receipt = image.Receipts[0];
        _ = await Assert.That((receipt.LogIndex, receipt.Term, receipt.ResolvedUtc)).IsEqualTo((1UL, 1UL, DateTime.UnixEpoch));
        _ = await Assert.That(receipt.RoutingKey.Span.SequenceEqual("gone"u8)).IsTrue();
        _ = await Assert.That(receipt.OutcomePayload.Span.SequenceEqual("gone"u8)).IsTrue();
    }

    private static async Task LosePayloadAsync(string directory, RangeTransferRecord seal, byte[] bytes, CancellationToken token)
    {
        var path = GroupLogFile.ActivePath(directory, Target.StorageId);
        var wal = await File.ReadAllBytesAsync(path, token);
        var offset = wal.AsSpan().IndexOf(bytes);
        _ = await Assert.That(offset).IsGreaterThan(GroupLogSlots.HeaderSize);
        var manifest = seal.Encode();
        var position = wal.AsSpan().IndexOf(manifest);
        _ = await Assert.That(position).IsGreaterThanOrEqualTo(offset + bytes.Length);
        using (var handle = File.OpenHandle(path, FileMode.Open, FileAccess.Write, FileShare.None, FileOptions.Asynchronous))
            await RandomAccess.WriteAsync(handle, new byte[bytes.Length], offset, token);

        var damaged = await File.ReadAllBytesAsync(path, token);
        _ = await Assert.That(damaged.AsSpan().IndexOf(bytes)).IsEqualTo(-1);
        _ = await Assert.That(damaged.AsSpan(offset + bytes.Length).SequenceEqual(wal.AsSpan(offset + bytes.Length))).IsTrue();
    }

    internal static class Recovery
    {
        internal static (RangeTransferRecord Chunk, RangeTransferRecord Seal) CreateRecords(byte[] bytes)
        {
            var chunk = new RangeTransferRecord(Identity, new HandoffLogPosition(2, 2), RangeTransferStep.Chunk, Cut, 0, ReplicaTargetStageDigest.Hash(bytes), bytes);
            var seal = new RangeTransferRecord(
                Identity,
                new HandoffLogPosition(3, 2),
                RangeTransferStep.Seal,
                Cut,
                1,
                ReplicaTargetStageDigest.Extend(ReplicaTargetStageDigest.Empty, chunk.Digest),
                Seal: new HandoffLogPosition(3, 2));
            return (chunk, seal);
        }

        internal static async Task VerifyPinAsync(RangeServingPrefix state, IFollowerLog durable, RangeTransferRecord freeze, CancellationToken token)
        {
            var status = await durable.GetStatusAsync(token);
            var joint = new ReplicaVotingRecord(1, 1, ["a", "b", "c", "d"], new ReplicaVotingConfiguration(4, 7, 11));
            var pin = new RangeBatchPin(state.Image, status, state.Image.Applied, true, false);
            _ = await Assert.That(pin.Covers(freeze, true)).IsTrue();
            var changing = pin with { Status = status with { VotingConfiguration = joint } };
            _ = await Assert.That(changing.Covers(freeze, true)).IsFalse();
            _ = await Assert.That((pin with { InventoryThrough = Cut }).Covers(freeze, true)).IsFalse();
        }

        internal static string[] ExportNames(bool includeTail) => includeTail ? ["first", "second", "tail"] : ["first", "second"];

        internal static async Task<RangeDecision> StageLeaderAsync(
            string root,
            RangeDecision decision,
            (RangeTransferRecord Chunk, RangeTransferRecord Seal, byte[] Bytes) stage,
            Func<RangeParticipant> create,
            CancellationToken token)
        {
            var (chunk, seal, bytes) = stage;
            using var leader = new TempDirectory("range-sealing-log");
            await StageAsync(leader);
            await StageAsync(root);
            await LosePayloadAsync(leader, seal, bytes, token);
            var options = new FollowerLogOptions { LocalNodeId = "a", TimeProvider = TimeProvider.System, ShutdownTimeProvider = TimeProvider.System };
            await using var damaged = new FollowerLog(
                leader,
                Target.StorageId,
                GroupComposition.Create(Target.StorageId),
                NullLogger<FollowerLog>.Instance,
                options,
                ClusterId);
            _ = await NodeAsyncAssert.ThrowsAsync<InvalidDataException>(damaged.OpenAsync(token), TimeSpan.FromSeconds(3), TimeProvider.System, token);
            _ = await Assert.That(damaged.Readiness).IsEqualTo(FollowerLogReadiness.Failed);
            return decision with { Barrier = Cut, Ready = seal.Position, Digest = seal.Digest, Decision = 8, DecisionTerm = 3 };

            async Task StageAsync(string folder)
            {
                await using var registry = Registry(folder);
                var log = await OpenAsync(registry, Target, token);
                await SeedAsync(log, Target, token);
                var participant = create();
                _ = await participant.RestoreAsync(log, 1, token);
                foreach (var item in new[] { chunk, seal })
                {
                    await AppendAsync(log, item, token);
                    _ = await participant.ApplyAsync(item, token);
                    _ = await log.AdvanceAppliedAsync(item.Position.Index, token);
                }
            }
        }

        internal static async Task InterruptInstallAsync(
            string root,
            Func<RangeParticipant> create,
            (RangeTransferRecord Seal, RangeTransferRecord Activate) records,
            InterruptedInstall interrupted,
            int stopAfter,
            CancellationToken token)
        {
            var (seal, activate) = records;

            // Catalog evidence alone cannot reconstruct bytes on an empty participant.
            using (var newRoot = new TempDirectory("range-unseeded"))
            await using (var missing = Registry(newRoot))
            {
                var log = await OpenAsync(missing, Target, token);
                await SeedAsync(log, Target, token);
                _ = await Assert.That(RangeParticipantStage.OpenAsync(log, activate, token)).Throws<InvalidDataException>();
            }

            await using (var registry = Registry(root))
            {
                var log = await OpenAsync(registry, Target, token);
                var participant = create();
                var sealedPrefix = await participant.RestoreAsync(log, 3, token);
                _ = await Assert.That(sealedPrefix!.ForkReplay().Latest(Identity.Attempt)).IsEqualTo(seal);
                await AppendAsync(log, activate, token);
                var apply = participant.ApplyAsync(activate, token).AsTask();
                try
                {
                    if (await Task.WhenAny(interrupted.Paused.Task, apply).WaitAsync(token) == apply)
                        throw new InvalidOperationException("The expected installation boundary was skipped.", apply.Exception);
                    _ = await Assert.That(interrupted.Installed).IsEqualTo(stopAfter);
                    _ = await Assert.That(participant.Capture(3).IsEmpty && participant.Capture(4).IsEmpty).IsTrue();
                    _ = await Assert.That(sealedPrefix.Covers(ClusterId, 3, 1, 2, "cache", "second")).IsFalse();
                    _ = await Assert.That((await log.GetStatusAsync(token)).LastAppliedIndex).IsEqualTo(3UL);
                }
                finally
                {
                    interrupted.Resume.SetResult();
                }

                _ = await Assert.That(apply).Throws<IOException>();
                _ = await Assert.That(participant.Capture(4).IsEmpty).IsTrue();
            }
        }

        internal static async Task ReplayActivationAsync(
            string root,
            (Func<RangeParticipant> Create, Action Publish) control,
            (RangeTransferRecord Activate, RangeTransferRecord Publish) records,
            NodeCache<SlotValue> inventory,
            FusedWriteHarness harness,
            CancellationToken token)
        {
            var (activate, publish) = records;
            await using var registry = Registry(root);
            var log = await OpenAsync(registry, Target, token);
            var participant = control.Create();
            _ = await participant.RestoreAsync(log, 3, token);
            var status = await log.GetStatusAsync(token);
            _ = await Assert.That((status.LastAppliedIndex, status.CommitIndex)).IsEqualTo((3UL, 4UL));
            var entry = await log.ReadEntriesAsync(4, 1, token);
            var replayed = await participant.ApplyAsync(RangeTransferRecord.Decode(entry.Entries[0].PayloadSpan), token);
            _ = await Assert.That(replayed.Covers(ClusterId, 4, 1, 2, "cache", "first")).IsFalse();
            await VerifyImportedOutcomeAsync(replayed.Image);
            _ = await Assert.That(replayed.Image.Imports[0].Activation).IsEqualTo(activate.Position);
            _ = await log.AdvanceAppliedAsync(4, token);
            control.Publish();
            await AppendAsync(log, publish, token);
            var ready = await participant.ApplyAsync(publish, token);
            _ = await log.AdvanceAppliedAsync(5, token);
            foreach (var name in new[] { "first", "second", "tail" })
            {
                _ = await Assert.That(ready.Covers(ClusterId, 5, 1, 2, "cache", name)).IsTrue();
                inventory.Set(new SlotKey("cache", name), new SlotEntry<SlotValue>(SlotValue.FromText(name)), token);
                var stored = harness.Physical.RawReader.GetEntryRaw(new CacheKey("cache", name), token)!;
                _ = await Assert.That(stored.ReplicaOrigin).IsEqualTo(new ReplicaEntryOrigin(Target.GroupId, 4));
                _ = await Assert.That(System.Text.Encoding.UTF8.GetString(stored.Value.Memory.Span)).IsEqualTo(name);
                _ = await Assert.That(stored.Version).IsEqualTo(string.Equals(name, "first", StringComparison.Ordinal) ? 11L : 12L);
            }

            log.BindRangeCapture(ClusterId, participant.Capture);
            _ = await Assert.That(await log.CompactThroughAsync(5, token)).IsEqualTo(GroupCompactionOutcome.Compacted);
        }

        internal static async Task VerifyObsoleteAsync(
            (FusedWriteHarness Harness, StallableJournal Journal) storage,
            (NodeCache<SlotValue> Inventory, RangeTransferPayload Payload) target,
            NodeCacheEntry<StoredValue> previous,
            RangeServingPrefix restored,
            RangeTransferRecord publish,
            CancellationToken token)
        {
            var (harness, journal) = storage;
            var (inventory, payload) = target;
            var obsolete = new CacheKey("cache", "obsolete");
            inventory.Set(new SlotKey("cache", obsolete.Key), new SlotEntry<SlotValue>(SlotValue.FromText("obsolete")), token);
            await harness.Cache.SetEntryAsync(NewOperationId(), obsolete, previous, null, (true, null), token);
            var prior = new RangeChange(
                Guid.NewGuid(),
                Guid.NewGuid(),
                1,
                1,
                [Child with { Epoch = 1 }],
                [Parent with { Epoch = 2 }]);
            var cleanup = new RangeTransferRecord(
                RangeHandoffProof.Identity(ClusterId, prior),
                new HandoffLogPosition(3, 2),
                RangeTransferStep.Retire,
                Cut,
                0,
                ReplicaTargetStageDigest.Empty,
                Seal: new HandoffLogPosition(2, 2),
                Decision: new HandoffLogPosition(4, 3),
                Publication: new HandoffLogPosition(5, 3));

            for (var pass = 0; pass < 2; pass++)
            {
                await payload.RetireAsync(cleanup, IsCleanup, token);
                _ = await Assert.That(harness.Physical.GetEntry(obsolete, token)).IsNull();
                _ = await Assert.That(restored.ForkReplay().Latest(Identity.Attempt)).IsEqualTo(publish);
                await VerifyImportedOutcomeAsync(restored.Image);
            }

            await journal.ShutdownAsync();
            var physical = await harness.RecoverAsync(token);
            foreach (var name in new[] { "first", "second", "tail" })
            {
                var value = physical.GetEntry(new CacheKey("cache", name), token);
                _ = await Assert.That(value?.ReplicaOrigin).IsEqualTo(new ReplicaEntryOrigin(Target.GroupId, string.Equals(name, "first", StringComparison.Ordinal) ? 6UL : 4UL));
                _ = await Assert.That(System.Text.Encoding.UTF8.GetString(value!.Value.Memory.Span)).IsEqualTo(string.Equals(name, "first", StringComparison.Ordinal) ? "newer" : name);
            }

            _ = await Assert.That(physical.GetEntry(obsolete, token)).IsNull();
            return;

            bool IsCleanup(RangeTransferRecord candidate)
            {
                return candidate == cleanup;
            }
        }

        internal static async Task ReleaseSiblingAsync(
            string root,
            RangeGroupImage seed,
            (RangeTransferRecord A, RangeTransferRecord B, RangeTransferRecord Release) records,
            Func<RangeParticipant> create,
            Action release,
            CancellationToken token)
        {
            var (a, b, releaseB) = records;
            await using var registry = Registry(root);
            var log = await OpenAsync(registry, Source, token);
            _ = await log.AdvanceCommitAsync(1, token);
            _ = await log.AdvanceAppliedAsync(1, token);
            log.BindRangeCapture(ClusterId, _ => seed.Pack());
            _ = await Assert.That(await log.CompactThroughAsync(1, token)).IsEqualTo(GroupCompactionOutcome.Compacted);
            var participant = create();
            _ = await participant.RestoreAsync(log, 1, token);
            foreach (var record in new[] { a, b, releaseB })
            {
                if (record == releaseB)
                    release();
                _ = await Assert.That(participant.Authorizes(record)).IsTrue();
                await AppendAsync(log, record, token);
                _ = await participant.ApplyAsync(record, token);
                _ = await log.AdvanceAppliedAsync(record.Position.Index, token);
            }

            log.BindRangeCapture(ClusterId, participant.Capture);
            _ = await Assert.That(await log.CompactThroughAsync(4, token)).IsEqualTo(GroupCompactionOutcome.NotReady);
            _ = await Assert.That((await log.ReadEntriesAsync(2, 1, token)).Entries[0].PayloadSpan.SequenceEqual(a.Encode())).IsTrue();
        }

        internal static RangeDecision Reserve(in RangeRoute route, ulong revision)
        {
            return new RangeDecision(
                new RangeChange(
                    Guid.NewGuid(),
                    Guid.NewGuid(),
                    1,
                    1,
                    [route],
                    [route with { Id = Guid.NewGuid(), Epoch = 2, Owner = Target.GroupId }]),
                revision);
        }

        internal static async Task<(FollowerLogEntry Entry, RangeParticipant Replay)> RestoreRetiredAsync(
            (QuotaFixture Fixture, FusedWriteHarness Harness) storage,
            IFollowerLog log,
            (RangeChange Change, RangeGroupImage Image) stateBefore,
            (ReadOnlyMemory<byte> Mutation, bool Atomic) operation,
            CancellationToken token)
        {
            var (fixture, harness) = storage;
            var (change, image) = stateBefore;
            var (mutation, atomic) = operation;
            var id = RangeHandoffProof.Identity(ClusterId, change);
            if (atomic)
                mutation = AtomicRemoval(fixture);

            var entry = new FollowerLogEntry(3, 2, mutation);
            _ = await Assert.That((await log.AppendAsync(new FollowerLogAppendRequest("b", 2, 2, 2, 2, new[] { entry }), token)).Success).IsTrue();
            _ = await log.AdvanceCommitAsync(3, token);
            var freeze = Freeze with { Identity = id, Position = new HandoffLogPosition(4, 2), Freeze = new HandoffLogPosition(4, 2) };
            await AppendAsync(log, freeze, token);
            var retirement = freeze with
            {
                Step = RangeTransferStep.Retire,
                Position = new HandoffLogPosition(5, 2),
                Seal = new HandoffLogPosition(2, 2),
                Decision = new HandoffLogPosition(8, 3),
                Publication = new HandoffLogPosition(10, 3),
            };
            await AppendAsync(log, retirement, token);
            var decision = new RangeDecision(
                change,
                6,
                freeze.Position,
                retirement.Seal,
                retirement.Digest,
                8,
                Applied: new HandoffLogPosition(3, 2),
                Published: 10,
                Cleanup: retirement.Position,
                DecisionTerm: 3,
                PublicationTerm: 3);
            var state = Catalog(decision);
            var ranges = state.Ranges!;
            state = state with { Ranges = ranges with { Routes = [.. image.Owned], Metadata = ranges.Metadata with { NamespaceQuota = new RangeNamespaceQuota(1, 1) } } };
            var payload = new RangeTransferPayload(
                new NodeCache<SlotValue>(harness.Clock, null, (null, true)).RangeKeys(),
                harness.Physical.RawReader,
                harness.Cache);
            var replay = new RangeParticipant(
                ClusterId,
                fixture.Plan.GroupId,
                () => state,
                payload,
                static (_, _) => throw new InvalidOperationException("Unexpected source activation."));
            _ = await replay.RestoreAsync(log, 2, token);
            return (entry, replay);
        }

        private static ReadOnlyMemory<byte> AtomicRemoval(QuotaFixture fixture)
        {
            var keys = ReplicaAtomicRemove.ValidateKeys(["gone", "held"]);
            var encoded = ReplicaAtomicRemove.EncodeKeys(keys);
            var remove = Removal(3);
            return fixture.Participant.PrepareMutation(remove with
            {
                OperationFingerprint = ReplicaOperationFingerprints.RemoveMany(remove.OperationId, "cache", keys, encoded),
                MutationKind = ReplicaAtomicRemove.Kind,
                MutationPayload = encoded,
                OutcomePayload = ReplicaAtomicRemove.EncodeRemoved(1),
                RangeFramed = true,
            });
        }
    }

    internal sealed class InterruptedInstall : IReplicaCacheMutations<StoredValue>
    {
        private readonly IReplicaCacheMutations<StoredValue> _inner;
        private readonly int _cut;
        private bool _failed;

        internal InterruptedInstall(IReplicaCacheMutations<StoredValue> inner, int cut)
        {
            _inner = inner;
            _cut = cut;
        }

        internal TaskCompletionSource Paused { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal TaskCompletionSource Resume { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal int Installed { get; private set; }

        public ValueTask<bool> RemoveAsync(
            string operationId,
            CacheKey cacheKey,
            bool replicaApply,
            CancellationToken cancellationToken,
            object? scope = null,
            ReplicaEntryOrigin retiredThrough = default) =>
            _inner.RemoveAsync(operationId, cacheKey, replicaApply, cancellationToken, scope, retiredThrough);

        public async ValueTask SetEntryAsync(
            string operationId,
            CacheKey cacheKey,
            NodeCacheEntry<StoredValue> entry,
            int? encodedLength,
            (bool ReplicaApply, object? Scope) mutation,
            CancellationToken cancellationToken)
        {
            if (_cut == 0)
                await InterruptAsync(cancellationToken);
            await _inner.SetEntryAsync(operationId, cacheKey, entry, encodedLength, mutation, cancellationToken);
            if (++Installed == _cut)
                await InterruptAsync(cancellationToken);
        }

        private async Task InterruptAsync(CancellationToken token)
        {
            if (_failed)
                return;
            _failed = true;
            Paused.SetResult();
            await Resume.Task.WaitAsync(token);
            throw new IOException("Interrupted after the requested install boundary.");
        }
    }
}
