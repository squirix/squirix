using System;
using System.IO;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Core;
using Squirix.Server.Node.Hosting;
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

/// <summary>Verifies durable handoff boundaries across changes in authority.</summary>
public sealed class ReplicaStageRecoveryTests
{
    private const string Hot = "a{recovered}";
    private const string Middle = "b{recovered}";
    private const string Tail = "c{recovered}";

    /// <summary>Recover an interrupted activation from the target WAL alone, then replay the compacted command after an overwrite.</summary>
    /// <param name="stop">Number of installed entries before catalog confirmation becomes unavailable.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(0)]
    [Arguments(1)]
    [Arguments(2)]
    public async Task InterruptedActivationRequiresWholeImage(int stop, CancellationToken token)
    {
        using var directory = new TempDirectory("target-only-recovery");
        await using var journal = await StallableJournal.CreateAsync(directory, false, token);
        var harness = new FusedWriteHarness(directory, journal);
        var interval = Intent with { Slot = RedisHashSlot.GetSlot(Hot) };
        var now = TimeProvider.System.GetUtcNow().UtcDateTime;
        var receipt = new GroupIdempotencyRecord("cache", NewOperationId(), new byte[] { 51 }, new byte[] { 71 }, GroupRecordKind.UserMutation, now, now, 24, 4)
        {
            RoutingKey = Encoding.UTF8.GetBytes(Hot),
        };
        var prior = new ReplicaEntryOrigin(Target, 1);
        await harness.Cache.SetEntryAsync(NewOperationId(), new CacheKey("cache", Hot), Entry("prior").WithReplicaOrigin(in prior), null, (true, null), token);
        var activation = await InterruptAsync(directory, harness, interval, receipt, stop, token);
        await FinishAsync(directory, harness, activation, receipt, token);
        await ReplayCompactedAsync(directory, harness, activation, receipt, token);
        await journal.ShutdownAsync();
        var restored = await harness.RecoverAsync(token);
        await ExpectValueAsync(restored, Hot, "newest", token);
        await ExpectValueAsync(restored, Middle, "copied", token);
        await ExpectValueAsync(restored, Tail, "copied", token);
    }

    /// <summary>A late retirement must preserve the next generation of the same group and the concurrent image.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task StaleRetirementKeepsReturnedGeneration(CancellationToken token)
    {
        using var directory = new TempDirectory("returned-generation");
        await using var journal = await StallableJournal.CreateAsync(directory, false, token);
        var harness = new FusedWriteHarness(directory, journal);
        var interval = Intent with { Slot = RedisHashSlot.GetSlot(Hot), Epoch = 2 };
        var now = TimeProvider.System.GetUtcNow().UtcDateTime;
        var receipt = new GroupIdempotencyRecord("cache", NewOperationId(), new byte[] { 37 }, new byte[] { 15 }, GroupRecordKind.UserMutation, now, now, 27, 4)
        {
            RoutingKey = Encoding.UTF8.GetBytes(Hot),
        };
        var activation = await InterruptAsync(directory, harness, interval, receipt, 1, token);
        await FinishAsync(directory, harness, activation, receipt, token);
        await using var log = Open(directory, TimeProvider.System);
        await log.OpenAsync(token);
        byte[] concurrent = [81, 63];
        await AppendAsync(log, Chunk(Intent, 4, 0, concurrent), token);
        await ApplyThroughAsync(log, 4, token);
        var prior = interval with { Source = Target, Target = Source, Epoch = 1, ClaimIndex = 3, AttemptIndex = 4 };
        await DelayedCleanupAsync(harness, prior, token);
        var release = new ReplicaTargetStageRecord(
            1, ReplicaTargetStageTests.Cluster, new(5, 3), ReplicaTargetStageAction.ReleaseSource, prior, new(1, 1), Digest: ReplicaTargetStageDigest.Empty, ActivationDecisionIndex: 6, SealedAt: new(2, 1), SourceImage: true);
        await AppendAsync(log, release, token);
        await ApplyThroughAsync(log, 5, token);
        IFollowerLog follower = log;
        var live = (await follower.ReadTargetStageAsync(interval.Slot, 5, token))!;
        _ = await Assert.That((live.Intent, live.ActivationDecisionIndex)).IsEqualTo((interval, 12UL));
        var other = (await ReadStageAsync(log, 5, token))!;
        _ = await Assert.That((await ReplicaHandoffImageReader.ReadChunkAsync(log, other, 0, token)).Span.SequenceEqual(concurrent)).IsTrue();
        await ExpectReceiptAsync(log, receipt);
        await ExpectValueAsync(harness.Physical, Hot, "newest", token);
        await journal.ShutdownAsync();
        await ExpectValueAsync(await harness.RecoverAsync(token), Hot, "newest", token);
    }

    private static async Task DelayedCleanupAsync(FusedWriteHarness harness, HandoffInterval prior, CancellationToken token)
    {
        var origin = new ReplicaEntryOrigin(Target, 40);
        await harness.Cache.SetEntryAsync(NewOperationId(), new CacheKey("cache", Hot), Entry("newest").WithReplicaOrigin(in origin), null, (true, null), token);
        var stale = new ReplicaEntryOrigin(Target, 1);
        const string obsolete = "d{recovered}";
        await harness.Cache.SetEntryAsync(NewOperationId(), new CacheKey("cache", obsolete), Entry("obsolete").WithReplicaOrigin(in stale), null, (true, null), token);
        var retirement = new ReplicaSourceHandoffRecord(1, ReplicaTargetStageTests.Cluster, new(2, 1), ReplicaSourceHandoffAction.Retire, prior, 6, new(1, 1), new(8, 3), new(9, 3));
        var cleanup = new ReplicaSourceRetirement(harness.Cache, harness.Physical);
        await cleanup.ReclaimAsync(retirement, token);
        _ = await Assert.That(harness.Physical.GetEntry(new CacheKey("cache", obsolete), token)).IsNull();
        await cleanup.ReclaimRecoveredAsync(Target, [new(prior.Slot, 1, 4, retirement.Position, RetiredAll: true)], token);
        await ExpectValueAsync(harness.Physical, Tail, "copied", token);
    }

    private static async Task<ReplicaTargetStageRecord> InterruptAsync(
        string directory, FusedWriteHarness harness, HandoffInterval intent, GroupIdempotencyRecord receipt, int stop, CancellationToken token)
    {
        await using var log = Open(directory, TimeProvider.System);
        await log.OpenSeededAsync(token);
        var item = new ReplicaHandoffImageItem(Outcome: receipt);
        byte[] bytes = [.. EncodeKey(Hot), .. EncodeKey(Middle), .. ReplicaHandoffImageCodec.Encode(in item), .. EncodeKey(Tail)];
        var hash = ReplicaTargetStageDigest.Extend(ReplicaTargetStageDigest.Empty, ReplicaTargetStageDigest.Hash(bytes));
        var seal = new ReplicaTargetStageRecord(1, ReplicaTargetStageTests.Cluster, new(2, 2), ReplicaTargetStageAction.Seal, intent, FrozenAt, 1, Digest: hash);
        var activation = seal with { Position = new(3, 2), Action = ReplicaTargetStageAction.Activate, ActivationDecisionIndex = 12, SealedAt = seal.Position };
        await AppendAsync(log, Chunk(intent, 1, 0, bytes), token);
        await AppendAsync(log, seal, token);
        await ApplyThroughAsync(log, 2, token);
        IFollowerLog follower = log;
        var evidence = (await follower.ReadTargetStageAsync(intent.Slot, 2, token))!;
        var digestOnly = new ReplicaHandoffImageReader(log, evidence with { ChunkIndexes = [] });
        _ = await NodeAsyncAssert.ThrowsAsync<InvalidDataException>(digestOnly.ValidateAsync(token), TimeSpan.FromSeconds(2), TimeProvider.System, token);
        await new ReplicaHandoffImageReader(log, evidence).ValidateAsync(token);
        await AppendAsync(log, activation, token);
        _ = await Assert.That((await log.AdvanceCommitAsync(3, token)).Success).IsTrue();
        _ = await ReplicaOutcomeRecovery.RestoreAsync(log, TimeProvider.System, token, true);
        var applier = RecoveryApplier(harness, intent, stop);
        _ = await NodeAsyncAssert.ThrowsAsync<ReplicaUnseededException>(applier.CatchUpAsync(log, 2, 3, token), TimeSpan.FromSeconds(2), TimeProvider.System, token);
        _ = await Assert.That(applier.AppliedIndex).IsEqualTo(2UL);
        await ExpectValueAsync(harness.Physical, Hot, stop == 0 ? "prior" : "copied", token);
        if (stop == 2)
            await ExpectValueAsync(harness.Physical, Middle, "copied", token);
        else
            _ = await Assert.That(harness.Physical.GetEntry(new CacheKey("cache", Middle), token)).IsNull();

        _ = await Assert.That(harness.Physical.GetEntry(new CacheKey("cache", Tail), token)).IsNull();
        var lookup = log.Idempotency.Lookup("cache", receipt.OperationId, receipt.OperationFingerprint.Span, out _);
        _ = await Assert.That(lookup).IsEqualTo(stop == 2 ? GroupIdempotencyLookup.Found : GroupIdempotencyLookup.Miss);
        _ = await Assert.That((await log.CaptureSnapshotAsync(token)).Outcome).IsEqualTo(GroupSnapshotCaptureOutcome.NotReady);
        var retry = new HandoffStageRun(1, new HandoffLogPosition(4, 3));
        _ = await Assert.That(retry.Prepare(0, activation, await follower.ReadTargetStageAsync(intent.Slot, 3, token))).IsNull();
        _ = await Assert.That((await retry.ReadResultsAsync(log, applier.AppliedIndex, token))[0]).IsNull();
        return activation;
    }

    private static async Task FinishAsync(
        string directory, FusedWriteHarness harness, ReplicaTargetStageRecord activation, GroupIdempotencyRecord receipt, CancellationToken token)
    {
        await using var log = Open(directory, TimeProvider.System);
        await log.OpenAsync(token);
        var status = await log.GetStatusAsync(token);
        _ = await Assert.That((status.LastAppliedIndex, status.CommitIndex)).IsEqualTo((2UL, 3UL));
        _ = await ReplicaOutcomeRecovery.RestoreAsync(log, TimeProvider.System, token, true);
        var successor = RecoveryApplier(harness, activation.Intent, 3);
        await successor.CatchUpAsync(log, 2, 3, token);
        _ = await Assert.That((await log.AdvanceAppliedAsync(successor.AppliedIndex, token)).Success).IsTrue();
        foreach (var key in new[] { Hot, Middle, Tail })
            await ExpectValueAsync(harness.Physical, key, "copied", token);

        await ExpectReceiptAsync(log, receipt);
        var captured = await log.CaptureSnapshotAsync(token);
        _ = await Assert.That(captured.Outcome).IsEqualTo(GroupSnapshotCaptureOutcome.Captured);
        var slots = new CatalogSlotMap(1, [new CatalogSlotRange(0, RedisHashSlot.Count, Source, activation.Intent.Epoch)]);
        var old = new CatalogCheckpoint(ReplicaTargetStageTests.Cluster, 11, slots, null);
        var updated = new CatalogCheckpoint(ReplicaTargetStageTests.Cluster, 15, slots.Move(activation.Intent.Slot, slots.Find(activation.Intent.Slot), Target, 15), null);
        foreach (var view in new[] { old, updated })
        {
            var authority = ISlotEpochAuthority.Mock(MockBehavior.Strict);
            _ = authority.HasPublishedActivation(activation.Intent, 12).Returns(CatalogOwnerLocator.CoversActivation(view, activation.Intent, 12));
            _ = await Assert.That(ReplicaGroupCommitterTransfer.CanTransfer(captured.Snapshot, authority.Object)).IsEqualTo(view.Revision == 15);
        }

        _ = await Assert.That(await log.CompactThroughAsync(3, token)).IsEqualTo(GroupCompactionOutcome.Compacted);
    }

    private static async Task ReplayCompactedAsync(
        string directory, FusedWriteHarness harness, ReplicaTargetStageRecord activation, GroupIdempotencyRecord receipt, CancellationToken token)
    {
        await using var log = Open(directory, TimeProvider.System);
        await log.OpenAsync(token);
        var origin = new ReplicaEntryOrigin(Target, 40);
        await harness.Cache.SetEntryAsync(NewOperationId(), new CacheKey("cache", Hot), Entry("newest").WithReplicaOrigin(in origin), null, (true, null), token);
        await AppendAsync(log, activation with { Position = new(4, 3) }, token);
        _ = await Assert.That((await log.AdvanceCommitAsync(4, token)).Success).IsTrue();
        var applier = RecoveryApplier(harness, activation.Intent, 3);
        await applier.CatchUpAsync(log, 3, 4, token);
        _ = await Assert.That(applier.AppliedIndex).IsEqualTo(4UL);
        await ExpectReceiptAsync(log, receipt);
        await ExpectValueAsync(harness.Physical, Hot, "newest", token);
    }

    private static ReplicaGroupApplier RecoveryApplier(FusedWriteHarness harness, HandoffInterval intent, int stop)
    {
        var authority = ISlotEpochAuthority.Mock(MockBehavior.Strict);
        _ = authority.IsSourceAssignedLocally(Source, 12).Returns(false);
        foreach (var key in new[] { Hot, Middle, Tail })
            _ = authority.IsPublishedSource(Target, 3, "cache", key).Returns(false);
        _ = authority.CanApplyActivation(intent, 12, "cache", Hot).Returns(stop > 0 ? true : null);
        _ = authority.CanApplyActivation(intent, 12, "cache", Middle).Returns(stop > 1 ? true : null);
        _ = authority.CanApplyActivation(intent, 12, "cache", Tail).Returns(stop > 2 ? true : null);
        return new ReplicaGroupApplier(harness.Cache, NullLogger.Instance, Target.ToString("N"), "n1")
        {
            ReplicaGroup = Target,
            SourceAuthority = new ReplicaSourceAuthority(),
            TargetActivation = new ReplicaTargetActivation(harness.Cache, harness.Physical, static _ => null, authority.Object),
        };
    }

    private static byte[] EncodeKey(string key)
    {
        var item = new ReplicaHandoffImageItem(new ReplicaStateEntry("cache", Encoding.UTF8.GetBytes(key), ReplicaCacheApplier.EncodeEntry(Entry("copied")), 0));
        return ReplicaHandoffImageCodec.Encode(in item);
    }

    private static async Task ExpectReceiptAsync(FollowerLog log, GroupIdempotencyRecord expected)
    {
        var lookup = log.Idempotency.Lookup("cache", expected.OperationId, expected.OperationFingerprint.Span, out var actual);
        _ = await Assert.That(lookup).IsEqualTo(GroupIdempotencyLookup.Found);
        _ = await Assert.That((actual.LogIndex, actual.Term)).IsEqualTo((3UL, 2UL));
        _ = await Assert.That(actual.OutcomePayload.Span.SequenceEqual(expected.OutcomePayload.Span)).IsTrue();
        _ = await Assert.That(actual.RoutingKey.Span.SequenceEqual(expected.RoutingKey.Span)).IsTrue();
    }

    private static async Task ExpectValueAsync(ICacheOwner<StoredValue> cache, string key, string expected, CancellationToken token)
    {
        var current = cache.GetEntry(new CacheKey("cache", key), token);
        _ = await Assert.That(current).IsNotNull();
        _ = await Assert.That(Encoding.UTF8.GetString(current!.Value.Memory.Span)).IsEqualTo(expected);
    }
}
