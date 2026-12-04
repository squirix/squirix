using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.TestKit.Replication;
using Squirix.Testing;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Exercises target staging with real committed WAL entries and constrained closed snapshots.</summary>
public sealed class ReplicaTargetStageTests
{
    private const int SnapshotLimit = 8 * 1024;

    private static readonly Guid Cluster = new(31, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
    private static readonly Guid Source = new(32, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
    private static readonly Guid Target = new(33, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
    private static readonly HandoffInterval Intent = new(5, Source, Target, 1, 9, 10, null, null);
    private static readonly HandoffLogPosition FrozenAt = new(29, 4);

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

    private static byte[] MakeChunk(byte value)
    {
        var chunk = new byte[ReplicaTargetStageRecord.MaximumChunkBytes];
        Array.Fill(chunk, value);
        return chunk;
    }

    private static ReplicaTargetStageRecord Chunk(HandoffInterval intent, ulong index, int sequence, byte[] bytes) =>
        new(1, Cluster, new(index, 2), ReplicaTargetStageAction.Chunk, intent, FrozenAt, sequence, bytes);

    private static ValueTask<ReplicaTargetStageState?> ReadStageAsync(IFollowerLog log, ulong index, CancellationToken token) =>
        log.ReadTargetStageAsync(Intent.Slot, index, token);

    private static FollowerLog Open(string directory, TimeProvider clock)
    {
        var group = Target.ToString("N");
        var options = new FollowerLogOptions { TimeProvider = clock, ShutdownTimeProvider = TimeProvider.System, MaxSnapshotBytes = SnapshotLimit };
        return new FollowerLog(directory, group, GroupComposition.Create(group), NullLogger<FollowerLog>.Instance, options);
    }

    private static async Task AppendAsync(FollowerLog log, ReplicaTargetStageRecord record, CancellationToken token)
    {
        var status = await log.GetStatusAsync(token);
        var entry = new FollowerLogEntry(record.Position.Index, record.Position.Term, ReplicaTargetStageCodec.Encode(record));
        var policy = new ReplicaEntryPolicy(Cluster);
        _ = await Assert.That(policy.IsWellFormed(log.GroupId, in entry)).IsTrue();
        _ = await Assert.That(policy.IsWellFormed(Source.ToString("N"), in entry)).IsFalse();
        var append = new FollowerLogAppendRequest("n1", entry.Term, status.LastLogIndex, status.LastLogTerm, status.CommitIndex, new[] { entry });
        _ = await Assert.That((await log.AppendAsync(append, token)).Success).IsTrue();
    }

    private static async Task ApplyThroughAsync(FollowerLog log, ulong index, CancellationToken token)
    {
        _ = await Assert.That((await log.AdvanceCommitAsync(index, token)).Success).IsTrue();
        _ = await Assert.That((await log.AdvanceAppliedAsync(index, token)).Success).IsTrue();
    }
}
