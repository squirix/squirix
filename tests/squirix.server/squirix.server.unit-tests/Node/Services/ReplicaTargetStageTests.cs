using System;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Core;
using Squirix.Server.LocalCache;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.TestKit.Replication;
using Squirix.Server.UnitTests.Support;
using Squirix.Testing;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using TUnit.Mocks;
using TUnit.Mocks.Generated;
using static Squirix.Server.UnitTests.Node.Services.ReplicaOwnerTestKit;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Exercises target staging with real committed WAL entries and constrained closed snapshots.</summary>
public sealed class ReplicaTargetStageTests
{
    internal const int SnapshotLimit = 8 * 1024;

    internal static readonly Guid Cluster = new(31, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
    internal static readonly Guid Source = new(32, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
    internal static readonly Guid Target = new(33, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
    internal static readonly HandoffInterval Intent = new(5, Source, Target, 1, 9, 10, null, null);
    internal static readonly HandoffLogPosition FrozenAt = new(29, 4);

    /// <summary>A retained suffix larger than the closed-snapshot budget survives restart and retains the exact sealed image.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task LargeSealedStageSurvivesRestart(CancellationToken token)
    {
        using var directory = new TempDirectory("target-stage-large");
        byte[][] chunks = [MakeChunk(11), MakeChunk(23), MakeChunk(46), MakeChunk(75)];
        _ = await Assert.That(chunks.Length * chunks[0].Length > SnapshotLimit).IsTrue();
        var digest = ReplicaTargetStageDigest.Empty;
        await using (var written = Open(directory, TimeProvider.System))
        {
            await written.OpenSeededAsync(token);
            for (var index = 0; index < chunks.Length; index++)
            {
                var chunk = chunks[index];
                await AppendAsync(written, Chunk(Intent, ulong.CreateChecked(index + 1), index, chunk), token);
                digest = ReplicaTargetStageDigest.Extend(digest, ReplicaTargetStageDigest.Hash(chunk));
            }

            await AppendAsync(written, new(1, Cluster, new(5, 2), ReplicaTargetStageAction.Seal, Intent, FrozenAt, chunks.Length, Digest: digest), token);
            await ApplyThroughAsync(written, 5, token);
            _ = await Assert.That(await written.CompactThroughAsync(5, token)).IsEqualTo(GroupCompactionOutcome.NotReady);
            _ = await Assert.That((await written.CaptureSnapshotAsync(token)).Outcome).IsEqualTo(GroupSnapshotCaptureOutcome.NotReady);
        }

        await using var reopened = Open(directory, TimeProvider.System);
        await reopened.OpenAsync(token);
        var staged = (await ReadStageAsync(reopened, 5, token))!;
        HandoffLogPosition? source = FrozenAt;
        HandoffLogPosition? sealedAt = new(5, 2);
        _ = await Assert.That((staged.Intent, staged.SourceFreeze, staged.FirstIndex, staged.ChunkCount, staged.Digest, staged.Ready))
                        .IsEqualTo((Intent, source, 1UL, chunks.Length, digest, sealedAt));
        var retained = await reopened.ReadEntriesAsync(staged.FirstIndex, chunks.Length, token);
        _ = await Assert.That(retained.Entries.Count).IsEqualTo(chunks.Length);
        for (var index = 0; index < chunks.Length; index++)
        {
            var entry = retained.Entries[index];
            _ = await Assert.That(ReplicaTargetStageCodec.TryDecode(entry.PayloadSpan, entry.LogIndex, entry.Term, out var decoded)).IsTrue();
            _ = await Assert.That(decoded!.Payload.Span.SequenceEqual(chunks[index])).IsTrue();
        }

        _ = await Assert.That(reopened.Idempotency.HasUnresolvedThrough(5)).IsFalse();
    }

    /// <summary>Out-of-order chunks and wrong manifests cannot seal, and abort survives compaction without retaining bytes.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task StageAbortSurvivesCompaction(CancellationToken token)
    {
        using var directory = new TempDirectory("target-stage-abort");
        byte[] data = [21, 34];
        await using (var written = Open(directory, TimeProvider.System))
        {
            await written.OpenSeededAsync(token);
            await AppendAsync(written, Chunk(Intent, 1, 0, data), token);
            await AppendAsync(written, Chunk(Intent, 2, 2, data), token);
            await AppendAsync(written, Chunk(Intent, 3, 1, data) with { SourceFreeze = new(29, 5) }, token);
            await AppendAsync(written, new(1, Cluster, new(4, 2), ReplicaTargetStageAction.Seal, Intent, FrozenAt, 1, Digest: ReplicaTargetStageDigest.Empty), token);
            _ = await written.AdvanceCommitAsync(4, token);
            var pending = (await ReadStageAsync(written, 4, token))!;
            _ = await Assert.That(pending.ChunkCount).IsEqualTo(1);
            _ = await Assert.That(pending.Ready).IsNull();

            await AppendAsync(written, new(1, Cluster, new(5, 2), ReplicaTargetStageAction.Abort, Intent, AbortIndex: 11), token);
            await ApplyThroughAsync(written, 5, token);
            _ = await Assert.That(await written.CompactThroughAsync(5, token)).IsEqualTo(GroupCompactionOutcome.Compacted);
        }

        await using var reopened = Open(directory, TimeProvider.System);
        await reopened.OpenAsync(token);
        var restored = (await ReadStageAsync(reopened, 5, token))!;
        _ = await Assert.That((restored.Intent, restored.AbortIndex, restored.FirstIndex)).IsEqualTo((Intent, 11UL, 0UL));
        await AppendAsync(reopened, Chunk(Intent, 6, 0, data), token);
        _ = await reopened.AdvanceCommitAsync(6, token);
        _ = await Assert.That(await ReadStageAsync(reopened, 6, token)).IsEqualTo(restored);
        var retry = Intent with { AttemptIndex = 13 };
        await AppendAsync(reopened, Chunk(retry, 7, 0, data), token);
        _ = await reopened.AdvanceCommitAsync(7, token);
        var restarted = (await ReadStageAsync(reopened, 7, token))!;
        _ = await Assert.That((restarted.Intent, restarted.FirstIndex, restarted.IsAborted)).IsEqualTo((retry, 7UL, false));
    }

    /// <summary>A later catalog revision alone cannot authorize a transfer until the published cursor includes the whole interval.</summary>
    [Test]
    public async Task SnapshotWaitsForPublishedCursor()
    {
        var bound = HandoffBoundary.FromKey("cache", "b"u8);
        var intent = Intent with { Upper = bound };
        var slots = new CatalogSlotMap(1, [new CatalogSlotRange(0, RedisHashSlot.Count, Source, 1)]);
        var claim = new CatalogTransferClaim(Intent.Slot, Source, Target, 1, Intent.ClaimIndex);
        var catalog = new CatalogCheckpoint(Cluster, 14, slots, null) { Transfers = [claim] };
        _ = await Assert.That(CatalogOwnerLocator.CoversActivation(catalog, intent, 12)).IsFalse();
        var behind = claim with { CursorIndex = 13, Cursor = HandoffBoundary.FromKey("cache", "a"u8) };
        _ = await Assert.That(CatalogOwnerLocator.CoversActivation(catalog with { Transfers = [behind] }, intent, 12)).IsFalse();
        var published = catalog with { Transfers = [behind with { Cursor = bound }] };
        _ = await Assert.That(CatalogOwnerLocator.CoversActivation(published, intent, 12)).IsTrue();
        _ = await Assert.That(CatalogOwnerLocator.CoversActivation(published, Intent, 12)).IsFalse();
        var final = new CatalogCheckpoint(Cluster, 15, slots.Move(Intent.Slot, slots.Find(Intent.Slot), Target, 15), null);
        _ = await Assert.That(CatalogOwnerLocator.CoversActivation(final, Intent, 12)).IsTrue();
    }

    /// <summary>The exact applied activation can discard its chunk prefix and refuses replay after reopening.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task ExactActivationSurvivesCompaction(CancellationToken token)
    {
        using var directory = new TempDirectory("target-stage-activation");
        byte[] data = [69, 47];
        var digest = ReplicaTargetStageDigest.Extend(ReplicaTargetStageDigest.Empty, ReplicaTargetStageDigest.Hash(data));
        var sealedAt = new HandoffLogPosition(2, 2);
        var activation = new ReplicaTargetStageRecord(
            1,
            Cluster,
            new(4, 2),
            ReplicaTargetStageAction.Activate,
            Intent,
            FrozenAt,
            1,
            Digest: digest,
            ActivationDecisionIndex: 12,
            SealedAt: sealedAt);
        await using (var written = Open(directory, TimeProvider.System))
        {
            await written.OpenSeededAsync(token);
            await AppendAsync(written, Chunk(Intent, 1, 0, data), token);
            await AppendAsync(written, new(1, Cluster, sealedAt, ReplicaTargetStageAction.Seal, Intent, FrozenAt, 1, Digest: digest), token);
            await AppendAsync(written, activation with { Position = new(3, 2), Digest = ReplicaTargetStageDigest.Empty }, token);
            await ApplyThroughAsync(written, 3, token);
            _ = await Assert.That((await ReadStageAsync(written, 3, token))!.IsTerminal).IsFalse();
            await AppendAsync(written, activation, token);
            _ = await Assert.That((await written.AdvanceCommitAsync(4, token)).Success).IsTrue();
            _ = await Assert.That((await written.CaptureSnapshotAsync(token)).Outcome).IsEqualTo(GroupSnapshotCaptureOutcome.NotReady);
            await ApplyThroughAsync(written, 4, token);
            var capture = await written.CaptureSnapshotAsync(token);
            _ = await Assert.That(capture.Outcome).IsEqualTo(GroupSnapshotCaptureOutcome.Captured);
            var pending = ISlotEpochAuthority.Mock(MockBehavior.Strict);
            _ = pending.HasPublishedActivation(Intent, 12).Returns(false);
            _ = await Assert.That(ReplicaGroupCommitterTransfer.CanTransfer(capture.Snapshot, pending.Object)).IsFalse();
            var published = ISlotEpochAuthority.Mock(MockBehavior.Strict);
            _ = published.HasPublishedActivation(Intent, 12).Returns(true);
            _ = await Assert.That(ReplicaGroupCommitterTransfer.CanTransfer(capture.Snapshot, published.Object)).IsTrue();
            _ = await Assert.That(await written.CompactThroughAsync(4, token)).IsEqualTo(GroupCompactionOutcome.Compacted);
        }

        await using var reopened = Open(directory, TimeProvider.System);
        await reopened.OpenAsync(token);
        var restored = (await ReadStageAsync(reopened, 4, token))!;
        HandoffLogPosition? readiness = sealedAt;
        _ = await Assert.That((restored.ActivationDecisionIndex, restored.LastPosition, restored.Ready, restored.Digest))
            .IsEqualTo((12UL, activation.Position, readiness, digest));
        _ = await Assert.That(restored.ChunkIndexes.IsEmpty).IsTrue();
        await AppendAsync(reopened, activation with { Position = new(5, 2) }, token);
        await AppendAsync(reopened, new(1, Cluster, new(6, 2), ReplicaTargetStageAction.Abort, Intent, AbortIndex: 14), token);
        await ApplyThroughAsync(reopened, 6, token);
        _ = await Assert.That(await ReadStageAsync(reopened, 6, token)).IsEqualTo(restored);
    }

    /// <summary>A crash before compaction restores original retry bytes at the applied target position without restarting retention.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task AppliedActivationRestoresRetryOutcome(CancellationToken token)
    {
        using var directory = new TempDirectory("target-activation-outcome");
        var clock = new FakeTimeProvider(DateTimeOffset.UnixEpoch.AddMinutes(1));
        var id = RpcOperationIdentity.New();
        byte[] key = [107];
        byte[] fingerprint = [35, 52];
        byte[] bytes = [23, 17];
        var created = clock.GetUtcNow().UtcDateTime;
        var preserved = new GroupIdempotencyRecord("default", id, fingerprint, bytes, GroupRecordKind.UserMutation, created, created.AddMilliseconds(-1), 27, 4)
        {
            RoutingKey = key,
        };
        var item = new ReplicaHandoffImageItem(Outcome: preserved);
        var chunk = ReplicaHandoffImageCodec.Encode(in item);
        var hash = ReplicaTargetStageDigest.Extend(ReplicaTargetStageDigest.Empty, ReplicaTargetStageDigest.Hash(chunk));
        var readiness = new HandoffLogPosition(2, 2);
        await using (var written = Open(directory, clock))
        {
            await written.OpenSeededAsync(token);
            await AppendAsync(written, Chunk(Intent, 1, 0, chunk), token);
            await AppendAsync(written, new(1, Cluster, readiness, ReplicaTargetStageAction.Seal, Intent, FrozenAt, 1, Digest: hash), token);
            var activation = new ReplicaTargetStageRecord(
                1,
                Cluster,
                new(3, 2),
                ReplicaTargetStageAction.Activate,
                Intent,
                FrozenAt,
                1,
                Digest: hash,
                ActivationDecisionIndex: 12,
                SealedAt: readiness);
            await AppendAsync(written, activation, token);
            await ApplyThroughAsync(written, 3, token);
        }

        clock.Advance(TimeSpan.FromMinutes(1));
        await using var reopened = Open(directory, clock);
        await reopened.OpenAsync(token);
        _ = await Assert.That(await ReplicaOutcomeRecovery.RestoreAsync(reopened, clock, token, true)).IsEqualTo(1);
        _ = await Assert.That(reopened.Idempotency.Lookup("default", id, fingerprint, out var restored)).IsEqualTo(GroupIdempotencyLookup.Found);
        _ = await Assert.That((restored.LogIndex, restored.Term, restored.ResolvedUtc)).IsEqualTo((3UL, 2UL, preserved.ResolvedUtc));
        _ = await Assert.That(restored.RoutingKey.Span.SequenceEqual(key)).IsTrue();
        _ = await Assert.That(restored.OutcomePayload.Span.SequenceEqual(bytes)).IsTrue();
        clock.Advance(GroupIdempotencyState.DefaultRetention - TimeSpan.FromMinutes(1));
        _ = await Assert.That(reopened.Idempotency.Lookup("default", id, fingerprint, out _)).IsEqualTo(GroupIdempotencyLookup.Miss);
    }

    /// <summary>Replaying an old activation cannot overwrite or prune a prefix already returned to the other local group.</summary>
    /// <param name="partial">Whether the local commit index initially stops before the reverse freeze and retirement.</param>
    /// <param name="published">Whether the reverse transfer is published but awaiting retirement.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(false, false)]
    [Arguments(true, false)]
    [Arguments(true, true)]
    public async Task ReverseReplayPreservesReturnedPrefix(bool partial, bool published, CancellationToken token)
    {
        using var directory = new TempDirectory("target-reverse-replay");
        await using var log = Open(directory, TimeProvider.System);
        await log.OpenSeededAsync(token);
        var intent = Intent with { Slot = RedisHashSlot.GetSlot("a{reverse}") };
        await AppendReverseMoveAsync(log, intent, partial, token);
        var authority = ISlotEpochAuthority.Mock(MockBehavior.Strict);
        _ = authority.IsSourceAssignedLocally(Source, 12).Returns(false);
        _ = authority.IsPublishedSource(Target, 3, "cache", "z{reverse}").Returns(false);
        _ = authority.CanApplyActivation(intent, 12, "cache", "z{reverse}").Returns(true);
        if (partial)
        {
            foreach (var key in new[] { "a{reverse}", "b{reverse}" })
            {
                _ = authority.IsPublishedSource(Target, 3, "cache", key).Returns(published);
                if (!published)
                    _ = authority.CanApplyActivation(intent, 12, "cache", key).Returns(false);
            }
        }

        await using var journal = await StallableJournal.CreateAsync(directory, false, token);
        var harness = new FusedWriteHarness(directory, journal);
        var fresh = new ReplicaEntryOrigin(Source, 40);
        foreach (var key in new[] { "a{reverse}", "b{reverse}" })
            await harness.Cache.SetEntryAsync(NewOperationId(), "cache", key, Entry("fresh").WithReplicaOrigin(in fresh), null, (true, null), token);

        for (var pass = 0; pass < 2; pass++)
        {
            var applier = new ReplicaGroupApplier(harness.Cache, NullLogger.Instance, Target.ToString("N"), "n1")
            {
                ReplicaGroup = Target,
                SourceAuthority = new ReplicaSourceAuthority(),
                SourceRetirement = new ReplicaSourceRetirement(harness.Cache, harness.Physical),
                TargetActivation = new ReplicaTargetActivation(harness.Cache, harness.Physical, static _ => null, authority.Object),
            };
            if (partial && pass == 0)
            {
                await ReplayBeforeRetirementAsync(applier, log, token);
                await VerifyReverseAsync(harness.Physical, token);
                _ = await Assert.That((await log.AdvanceCommitAsync(5, token)).Success).IsTrue();
            }

            await applier.CatchUpAsync(log, 0, 5, token);
            _ = await Assert.That(applier.AppliedIndex).IsEqualTo(5UL);
            await VerifyReverseAsync(harness.Physical, token);
        }

        await journal.ShutdownAsync();
        await VerifyReverseAsync(await harness.RecoverAsync(token), token);
    }

    internal static ReplicaTargetStageRecord Chunk(HandoffInterval intent, ulong index, int sequence, byte[] bytes) =>
        new(1, Cluster, new(index, 2), ReplicaTargetStageAction.Chunk, intent, FrozenAt, sequence, bytes);

    internal static ValueTask<ReplicaTargetStageState?> ReadStageAsync(IFollowerLog log, ulong index, CancellationToken token) =>
        log.ReadTargetStageAsync(Intent.Slot, index, token);

    internal static FollowerLog Open(string directory, TimeProvider clock)
    {
        var group = Target.ToString("N");
        var options = new FollowerLogOptions { TimeProvider = clock, ShutdownTimeProvider = TimeProvider.System, MaxSnapshotBytes = SnapshotLimit };
        return new FollowerLog(directory, group, GroupComposition.Create(group), NullLogger<FollowerLog>.Instance, options);
    }

    internal static async Task AppendAsync(FollowerLog log, ReplicaTargetStageRecord record, CancellationToken token)
    {
        var status = await log.GetStatusAsync(token);
        var entry = new FollowerLogEntry(record.Position.Index, record.Position.Term, ReplicaTargetStageCodec.Encode(record));
        var policy = new ReplicaEntryPolicy(Cluster);
        _ = await Assert.That(policy.IsWellFormed(log.GroupId, in entry)).IsTrue();
        _ = await Assert.That(policy.IsWellFormed(Source.ToString("N"), in entry)).IsFalse();
        var append = new FollowerLogAppendRequest("n1", entry.Term, status.LastLogIndex, status.LastLogTerm, status.CommitIndex, new[] { entry });
        _ = await Assert.That((await log.AppendAsync(append, token)).Success).IsTrue();
    }

    internal static async Task ApplyThroughAsync(FollowerLog log, ulong index, CancellationToken token)
    {
        _ = await Assert.That((await log.AdvanceCommitAsync(index, token)).Success).IsTrue();
        _ = await Assert.That((await log.AdvanceAppliedAsync(index, token)).Success).IsTrue();
    }

    private static async Task VerifyReverseAsync(NodeCache<StoredValue> cache, CancellationToken token)
    {
        foreach (var key in new[] { "a{reverse}", "b{reverse}", "z{reverse}" })
        {
            var current = cache.GetEntry(new CacheKey("cache", key), token);
            var actual = current == null ? null : Encoding.UTF8.GetString(current.Value.Memory.Span);
            var returned = !string.Equals(key, "z{reverse}", StringComparison.Ordinal);
            var expected = returned ? new ReplicaEntryOrigin(Source, 40) : new ReplicaEntryOrigin(Target, 3);
            _ = await Assert.That(actual).IsEqualTo(returned ? "fresh" : "old").Because(key);
            _ = await Assert.That(current?.ReplicaOrigin == expected).IsTrue();
        }
    }

    private static async Task ReplayBeforeRetirementAsync(ReplicaGroupApplier applier, FollowerLog log, CancellationToken token)
    {
        Task replay;
        using (await applier.ReplayEffectGate.LockAsync(token))
        {
            replay = applier.CatchUpAsync(log, 0, 3, token);
            await applier.ReplayEffectGate.WaitUntilAsync(static gate => gate.HasWaiters, TimeSpan.FromSeconds(5), TimeProvider.System, token);
            _ = await Assert.That(applier.AppliedIndex).IsEqualTo(2UL);
        }

        await replay;
        _ = await Assert.That(applier.AppliedIndex).IsEqualTo(3UL);
    }

    private static async Task AppendReverseMoveAsync(FollowerLog log, HandoffInterval intent, bool partial, CancellationToken token)
    {
        var payload = ReplicaCacheApplier.EncodeEntry(Entry("old"));
        var first = new ReplicaHandoffImageItem(new ReplicaStateEntry("cache", Encoding.UTF8.GetBytes("a{reverse}"), payload, 0));
        var last = new ReplicaHandoffImageItem(new ReplicaStateEntry("cache", Encoding.UTF8.GetBytes("z{reverse}"), payload, 0));
        byte[] data = [.. ReplicaHandoffImageCodec.Encode(in first), .. ReplicaHandoffImageCodec.Encode(in last)];
        var digest = ReplicaTargetStageDigest.Extend(ReplicaTargetStageDigest.Empty, ReplicaTargetStageDigest.Hash(data));
        var ready = new HandoffLogPosition(2, 2);
        await AppendAsync(log, Chunk(intent, 1, 0, data), token);
        await AppendAsync(log, new(1, Cluster, ready, ReplicaTargetStageAction.Seal, intent, FrozenAt, 1, Digest: digest), token);
        var activation = new ReplicaTargetStageRecord(
            1,
            Cluster,
            new(3, 2),
            ReplicaTargetStageAction.Activate,
            intent,
            FrozenAt,
            1,
            Digest: digest,
            ActivationDecisionIndex: 12,
            SealedAt: ready);
        await AppendAsync(log, activation, token);
        var prefix = intent with
        {
            Source = Target,
            Target = Source,
            Epoch = 2,
            ClaimIndex = 15,
            AttemptIndex = 16,
            Upper = HandoffBoundary.FromKey("cache", "m{reverse}"u8),
        };
        var freeze = new ReplicaSourceHandoffRecord(1, Cluster, new(4, 2), ReplicaSourceHandoffAction.Freeze, prefix);
        var retire = new ReplicaSourceHandoffRecord(1, Cluster, new(5, 2), ReplicaSourceHandoffAction.Retire, prefix, 17, freeze.Position, new(30, 4), new(31, 4));
        FollowerLogEntry[] entries = [new(4, 2, ReplicaSourceHandoffCodec.Encode(freeze)), new(5, 2, ReplicaSourceHandoffCodec.Encode(retire))];
        var append = new FollowerLogAppendRequest("n1", 2, 3, 2, 0, entries);
        _ = await Assert.That((await log.AppendAsync(append, token)).Success).IsTrue();
        _ = await Assert.That((await log.AdvanceCommitAsync(partial ? 3UL : 5UL, token)).Success).IsTrue();
    }

    private static byte[] MakeChunk(byte value)
    {
        var chunk = new byte[ReplicaTargetStageRecord.MaximumChunkBytes];
        Array.Fill(chunk, value);
        return chunk;
    }
}
