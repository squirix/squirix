using System;
using System.IO;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Core;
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
using TUnit.Mocks;
using TUnit.Mocks.Generated;
using static Squirix.Server.UnitTests.Node.Services.ReplicaOwnerTestKit;
using static Squirix.Server.UnitTests.Node.Services.ReplicaTargetStageTests;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Verifies that a durable seal cannot replace the lost contents of a committed WAL frame.</summary>
public sealed class ReplicaStageDiskLossTests
{
    private const string Key = "committed{disk-loss}";

    /// <summary>Lose only the chunk on one volume and replay activation from an independent target WAL.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task LostChunkRequiresSurvivingReplica(CancellationToken token)
    {
        using var lost = new TempDirectory("lost-target-chunk");
        using var healthy = new TempDirectory("surviving-target-chunk");
        var intent = Intent with { Slot = RedisHashSlot.GetSlot(Key) };
        var now = TimeProvider.System.GetUtcNow().UtcDateTime;
        var receipt = new GroupIdempotencyRecord("cache", NewOperationId(), new byte[] { 17 }, new byte[] { 59 }, GroupRecordKind.UserMutation, now, now, 21, 3)
        {
            RoutingKey = Encoding.UTF8.GetBytes(Key),
        };
        var entry = new ReplicaHandoffImageItem(new ReplicaStateEntry("cache", receipt.RoutingKey, ReplicaCacheApplier.EncodeEntry(Entry("ack")), 0));
        var outcome = new ReplicaHandoffImageItem(Outcome: receipt);
        byte[] bytes = [.. ReplicaHandoffImageCodec.Encode(in entry), .. ReplicaHandoffImageCodec.Encode(in outcome)];
        var digest = ReplicaTargetStageDigest.Extend(ReplicaTargetStageDigest.Empty, ReplicaTargetStageDigest.Hash(bytes));
        var seal = new ReplicaTargetStageRecord(1, ReplicaTargetStageTests.Cluster, new(2, 2), ReplicaTargetStageAction.Seal, intent, FrozenAt, 1, Digest: digest);
        await StageAsync(lost, seal, bytes, token);
        await StageAsync(healthy, seal, bytes, token);
        await LosePayloadAsync(lost, seal, bytes, token);
        await using (var damaged = Open(lost, TimeProvider.System))
        {
            _ = await NodeAsyncAssert.ThrowsAsync<InvalidDataException>(damaged.OpenAsync(token), TimeSpan.FromSeconds(3), TimeProvider.System, token);
            _ = await Assert.That(damaged.Readiness).IsEqualTo(FollowerLogReadiness.Failed);
        }

        await ReplayAsync(healthy, seal, receipt, token);
    }

    private static async Task StageAsync(string directory, ReplicaTargetStageRecord seal, byte[] bytes, CancellationToken token)
    {
        await using var log = Open(directory, TimeProvider.System);
        await log.OpenSeededAsync(token);
        await AppendAsync(log, Chunk(seal.Intent, 1, 0, bytes), token);
        await AppendAsync(log, seal, token);
        await ApplyThroughAsync(log, 2, token);
        IFollowerLog follower = log;
        var ready = (await follower.ReadTargetStageAsync(seal.Intent.Slot, 2, token))!;
        _ = await Assert.That(ready.Ready).IsEqualTo(seal.Position);
        _ = await Assert.That(ready.Digest).IsEqualTo(seal.Digest);
        await new ReplicaHandoffImageReader(log, ready).ValidateAsync(token);
        var activation = seal with { Position = new(3, 2), Action = ReplicaTargetStageAction.Activate, ActivationDecisionIndex = 12, SealedAt = seal.Position };
        await AppendAsync(log, activation, token);
        _ = await Assert.That((await log.AdvanceCommitAsync(3, token)).Success).IsTrue();
    }

    private static async Task LosePayloadAsync(string directory, ReplicaTargetStageRecord seal, byte[] bytes, CancellationToken token)
    {
        var path = GroupLogFile.ActivePath(directory, Target.ToString("N"));
        var wal = await File.ReadAllBytesAsync(path, token);
        var offset = wal.AsSpan().IndexOf(bytes);
        _ = await Assert.That(offset).IsGreaterThan(GroupLogSlots.HeaderSize);
        var manifest = ReplicaTargetStageCodec.Encode(seal);
        var position = wal.AsSpan().IndexOf(manifest);
        _ = await Assert.That(position).IsGreaterThanOrEqualTo(offset + bytes.Length);
        using (var handle = File.OpenHandle(path, FileMode.Open, FileAccess.Write, FileShare.None, FileOptions.Asynchronous))
            await RandomAccess.WriteAsync(handle, new byte[bytes.Length], offset, token);

        var damaged = await File.ReadAllBytesAsync(path, token);
        _ = await Assert.That(damaged.AsSpan().IndexOf(bytes)).IsEqualTo(-1);
        _ = await Assert.That(damaged.AsSpan(offset + bytes.Length).SequenceEqual(wal.AsSpan(offset + bytes.Length))).IsTrue();
    }

    private static async Task ReplayAsync(string directory, ReplicaTargetStageRecord seal, GroupIdempotencyRecord expected, CancellationToken token)
    {
        await using var journal = await StallableJournal.CreateAsync(directory, false, token);
        var storage = new FusedWriteHarness(directory, journal);
        await using var log = Open(directory, TimeProvider.System);
        await log.OpenAsync(token);
        _ = await ReplicaOutcomeRecovery.RestoreAsync(log, TimeProvider.System, token, true);
        var authority = ISlotEpochAuthority.Mock(MockBehavior.Strict);
        _ = authority.IsSourceAssignedLocally(Source, 12).Returns(false);
        _ = authority.IsPublishedSource(Target, 3, "cache", Key).Returns(false);
        _ = authority.CanApplyActivation(seal.Intent, 12, "cache", Key).Returns(true);
        var applier = new ReplicaGroupApplier(storage.Cache, NullLogger.Instance, Target.ToString("N"), "n1")
        {
            ReplicaGroup = Target,
            SourceAuthority = new ReplicaSourceAuthority(),
            TargetActivation = new ReplicaTargetActivation(storage.Cache, storage.Physical, static _ => null, authority.Object),
        };
        var status = await log.GetStatusAsync(token);
        _ = await Assert.That((status.LastAppliedIndex, status.CommitIndex)).IsEqualTo((2UL, 3UL));
        await applier.CatchUpAsync(log, status.LastAppliedIndex, status.CommitIndex, token);
        _ = await Assert.That(applier.AppliedIndex).IsEqualTo(3UL);
        var restored = storage.Physical.GetEntry(new CacheKey("cache", Key), token);
        _ = await Assert.That(restored?.ReplicaOrigin).IsEqualTo(new ReplicaEntryOrigin(Target, 3));
        _ = await Assert.That(Encoding.UTF8.GetString(restored!.Value.Memory.Span)).IsEqualTo("ack");
        var result = log.Idempotency.Lookup("cache", expected.OperationId, expected.OperationFingerprint.Span, out var receipt);
        _ = await Assert.That(result).IsEqualTo(GroupIdempotencyLookup.Found);
        _ = await Assert.That((receipt.LogIndex, receipt.Term)).IsEqualTo((3UL, 2UL));
        _ = await Assert.That(receipt.OutcomePayload.Span.SequenceEqual(expected.OutcomePayload.Span)).IsTrue();
    }
}
