using System;
using System.IO;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.ClusterRuntime.Replication;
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
using TUnit.Core;
using static Squirix.Server.UnitTests.Node.Services.ReplicaOwnerTestKit;

namespace Squirix.Server.UnitTests.Node.Services;

public sealed partial class RangeTransferPayloadTests
{
    /// <summary>A failed durability barrier must be retried before any later commit can be deferred.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task FailedActivationCheckpointRemainsPending(CancellationToken token)
    {
        var attempts = 0;
        (string Group, ulong Index) persisted = default;
        var recovery = new RangeActivationRecovery { Pending = 5, PersistAsync = PersistAsync };
        _ = await NodeAsyncAssert.ThrowsAsync<IOException>(recovery.CheckpointAsync("target", 10, token), TimeSpan.FromSeconds(5), TimeProvider.System, token);
        _ = await Assert.That(recovery.Pending).IsEqualTo(5UL);
        await recovery.CheckpointAsync("target", 10, token);
        _ = await Assert.That(recovery.Pending).IsEqualTo(0UL);
        await recovery.CheckpointAsync("target", 11, token);
        _ = await Assert.That(attempts).IsEqualTo(2);
        _ = await Assert.That(persisted).IsEqualTo(("target", 5UL));
        return;

        Task PersistAsync(string group, ulong index, CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            persisted = (group, index);
            return ++attempts == 1 ? Task.FromException(new IOException("Injected checkpoint failure.")) : Task.CompletedTask;
        }
    }

    /// <summary>Replay must prove a newer physical write before skipping either an image item or a tombstone.</summary>
    /// <param name="present">Whether the frozen image contains the key.</param>
    /// <param name="proof">The relationship between the recovered cache and the target log.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(true, "committed")]
    [Arguments(false, "committed")]
    [Arguments(true, "foreign-origin")]
    [Arguments(false, "foreign-origin")]
    [Arguments(true, "uncommitted")]
    [Arguments(false, "uncommitted")]
    [Arguments(true, "beyond-replay")]
    [Arguments(false, "beyond-replay")]
    [Arguments(true, "wrong-key")]
    [Arguments(false, "wrong-key")]
    [Arguments(true, "wrong-index")]
    [Arguments(false, "wrong-index")]
    [Arguments(true, "foreign-owner")]
    [Arguments(false, "foreign-owner")]
    public async Task ReplayRequiresExactCommittedWrite(bool present, string proof, CancellationToken token)
    {
        using var root = new TempDirectory("range-activation-replay");
        await using var journal = await StallableJournal.CreateAsync(root, false, token);
        var harness = new FusedWriteHarness(root, journal);
        var inventory = new NodeCache<SlotValue>(harness.Clock, null, (null, true));
        var payload = new RangeTransferPayload(inventory.RangeKeys(), harness.Physical.RawReader, harness.Cache);
        var source = Guid.NewGuid();
        var target = Guid.NewGuid();
        var freeze = CreateReplayFreeze(source, target);
        var interval = freeze.Identity;
        var position = freeze.Position;
        var pin = ReplayPin(freeze, present);
        var key = new CacheKey("cache", "key");
        if (present)
            await PutAsync(new NodeCacheEntry<StoredValue>(StoredValue.FromText("old"), 11).WithReplicaOrigin(new ReplicaEntryOrigin(source, 5)));

        await using var stream = new MemoryStream();
        var length = await payload.ExportAsync(freeze, () => pin, stream, token);
        stream.Position = 0;
        var manifest = await RangeTransferChunks.SendAsync(freeze, stream, length, static (_, _, _, _) => ValueTask.CompletedTask, token);
        _ = await Assert.That(manifest.Count).IsEqualTo(1);
        var bytes = stream.ToArray();
        var chunk = new RangeTransferRecord(interval, new HandoffLogPosition(1, 2), RangeTransferStep.Chunk, position, 0, ReplicaTargetStageDigest.Hash(bytes), bytes);
        var seal = new RangeTransferRecord(
            interval,
            new HandoffLogPosition(2, 2),
            RangeTransferStep.Seal,
            position,
            manifest.Count,
            manifest.Digest,
            Seal: new HandoffLogPosition(2, 2));
        var activation = seal with { Position = new HandoffLogPosition(3, 2), Step = RangeTransferStep.Activate, Decision = new HandoffLogPosition(16, 3) };
        var latest = new NodeCacheEntry<StoredValue>(StoredValue.FromText("latest"), 12);
        var group = target.ToString("N");
        await AppendWritesAsync(root, group, (chunk, seal, activation), latest, key.Key, proof, token);

        var origin = new ReplicaEntryOrigin(
            string.Equals(proof, "foreign-origin", StringComparison.Ordinal) ? Guid.NewGuid() : target,
            string.Equals(proof, "wrong-index", StringComparison.Ordinal) ? 5UL : 4UL);
        var physical = latest.WithReplicaOrigin(in origin);
        await PutAsync(physical);
        await using var reopened = Open(root, group);
        await reopened.OpenSeededAsync(token);
        await VerifyReplayAsync(payload, manifest, activation, stream, reopened, proof, token);

        if (string.Equals(proof, "uncommitted", StringComparison.Ordinal) || string.Equals(proof, "beyond-replay", StringComparison.Ordinal))
            await VerifyDelayedReplayAsync(payload, manifest, activation, stream, reopened, key, token);

        var kept = harness.Physical.RawReader.GetEntryRaw(key, token)!;
        _ = await Assert.That(kept.ReplicaOrigin).IsEqualTo(origin);
        _ = await Assert.That(ReplicaCacheApplier.EncodeEntry(kept).AsSpan().SequenceEqual(ReplicaCacheApplier.EncodeEntry(physical))).IsTrue();
        return;

        async Task PutAsync(NodeCacheEntry<StoredValue> entry)
        {
            inventory.Set(new SlotKey(key.Namespace, key.Key), new SlotEntry<SlotValue>(SlotValue.FromText("index")), token);
            await harness.Cache.SetEntryAsync(NewOperationId(), key, entry, null, (true, null), token);
        }
    }

    private static async Task AppendWritesAsync(
        string root,
        string group,
        (RangeTransferRecord Chunk, RangeTransferRecord Seal, RangeTransferRecord Activation) records,
        NodeCacheEntry<StoredValue> latest,
        string key,
        string proof,
        CancellationToken token)
    {
        var (chunk, seal, activation) = records;
        var interval = activation.Identity;
        var route = interval.Parent;
        var source = route.Owner;
        var target = interval.Target;
        var authority = new RangeMutationCodec(
            interval.Cluster,
            route with { Owner = string.Equals(proof, "foreign-owner", StringComparison.Ordinal) ? source : target, Epoch = 2 },
            1);
        await using var log = Open(root, group);
        await log.OpenSeededAsync(token);
        FollowerLogEntry[] entries =
        [
            new(1, 2, chunk.Encode()),
            new(2, 2, seal.Encode()),
            new(3, 2, activation.Encode()),
            Write(4, string.Equals(proof, "wrong-key", StringComparison.Ordinal) ? "other" : key),
            Write(5, "another"),
        ];
        var request = new FollowerLogAppendRequest("n1", 2, 0, 0, 0, entries);
        _ = await Assert.That((await log.AppendAsync(request, token)).Success).IsTrue();
        _ = await Assert.That((await log.AdvanceCommitAsync(string.Equals(proof, "uncommitted", StringComparison.Ordinal) ? 3UL : 5UL, token)).Success).IsTrue();
        return;

        FollowerLogEntry Write(ulong index, string name)
        {
            var time = DateTimeOffset.FromUnixTimeMilliseconds(1_800_000_000_000);
            var operation = Guid.CreateVersion7(time).ToString("N");
            var record = new ReplicaLogRecord(
                index,
                2,
                operation,
                "cache",
                ReplicaOperationFingerprints.Set(operation, "cache", name, latest),
                GroupRecordKinds.UserMutation,
                "cache",
                Encoding.UTF8.GetBytes(name),
                ReplicaMutationKinds.Set,
                ReplicaCacheApplier.EncodeEntry(latest),
                ReplicaOutcomeCodec.Applied,
                0,
                time.UtcTicks,
                0);
            return new FollowerLogEntry(index, 2, authority.Encode(in record));
        }
    }

    private static RangeTransferRecord CreateReplayFreeze(Guid source, Guid target)
    {
        var route = new RangeRoute(Guid.NewGuid(), 0, RangeBoundaryCodec.EndOfSpace, source, 1);
        var interval = new RangeTransferIdentity(Guid.NewGuid(), Guid.NewGuid(), Guid.NewGuid(), route, 0, route.End, target, 1, 1, null, null);
        var position = new HandoffLogPosition(7, 2);
        return new RangeTransferRecord(interval, position, RangeTransferStep.Freeze, position, 0, ReplicaTargetStageDigest.Empty);
    }

    private static FollowerLog Open(string root, string group) => new(
        Path.Join(root, "target"),
        group,
        GroupComposition.Create(group),
        NullLogger<FollowerLog>.Instance,
        TimeProvider.System);

    private static RangeBatchPin ReplayPin(RangeTransferRecord freeze, bool present)
    {
        var interval = freeze.Identity;
        var route = interval.Parent;
        var source = route.Owner;
        var position = freeze.Position;
        var grant = new RangeGrantState("cache", 1, 10, 5, 5, present ? 1 : 0, []);
        var image = new RangeGroupImage(interval.Cluster, source, 1, position, [route], [new RangeRejectionFloor(0, route.End, 4)], [], [freeze.Encode()])
        {
            Quota = new RangeQuotaShare(10, 5),
            Grants = [present ? grant with { Keys = grant.Keys.Add("key") } : grant],
        };
        image = RangeOccupiedCharges.Source(image, freeze);
        var status = new FollowerLogStatus(source.ToString("N"), default, 1, 2, "a", 7, 2, 7, 7, FollowerLogReadiness.Ready, GroupMemberState.Complete)
        {
            VotingConfiguration = new ReplicaVotingRecord(1, 1, ["a", "b", "c"], new ReplicaVotingConfiguration(3, 7, 7)),
        };
        return new RangeBatchPin(image, status, position, true, false);
    }

    private static async Task VerifyDelayedReplayAsync(
        RangeTransferPayload payload,
        RangeTransferManifest manifest,
        RangeTransferRecord activation,
        MemoryStream stream,
        FollowerLog reopened,
        CacheKey key,
        CancellationToken token)
    {
        var before = payload.CurrentOrigin(key);
        var pending = RangeActivationRecovery.RequireReplayBoundaryAsync(payload, key, activation, reopened, 3, token);
        var fault = await NodeAsyncAssert.ThrowsAsync<ReplicaUnseededException>(pending, TimeSpan.FromSeconds(5), TimeProvider.System, token);
        _ = await Assert.That(ReplicaRetryableFault.Is(fault)).IsTrue();
        _ = await Assert.That(payload.CurrentOrigin(key)).IsEqualTo(before);

        _ = await Assert.That((await reopened.AdvanceCommitAsync(5, token)).Success).IsTrue();
        await RangeActivationRecovery.RequireReplayBoundaryAsync(payload, key, activation, reopened, 5, token);
        stream.Position = 0;
        _ = await payload.ActivateAsync(manifest, activation, stream, current => current == activation, token, (reopened, 5));
    }

    private static async Task VerifyReplayAsync(
        RangeTransferPayload payload,
        RangeTransferManifest manifest,
        RangeTransferRecord activation,
        MemoryStream stream,
        FollowerLog reopened,
        string proof,
        CancellationToken token)
    {
        var through = string.Equals(proof, "beyond-replay", StringComparison.Ordinal) ? 3UL : 5UL;
        var replay = payload.ActivateAsync(manifest, activation, stream, current => current == activation, token, (reopened, through));
        if (string.Equals(proof, "committed", StringComparison.Ordinal))
            _ = await replay;
        else
            _ = await NodeAsyncAssert.ThrowsAsync<InvalidDataException>(replay, TimeSpan.FromSeconds(5), TimeProvider.System, token);
    }
}
