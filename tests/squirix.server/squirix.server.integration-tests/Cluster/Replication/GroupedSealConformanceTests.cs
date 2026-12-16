using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.ProtocolModel;
using Squirix.Server.Cluster.Transport;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.TestKit.Replication;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>Matches grouped empty-seal replies against a model of exact committed and applied item identity.</summary>
public sealed class GroupedSealConformanceTests
{
    private static readonly Guid Cluster = new(1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
    private static readonly Guid Source = new(2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
    private static readonly Guid Target = new(3, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
    private static readonly ReplicaTargetStageRecord First = Seal(4, 8);
    private static readonly ReplicaTargetStageRecord Second = Seal(6, 9);
    private static readonly ReplicaTargetStageRecord Stale = Seal(5, 6);
    private static readonly ReplicaTargetStageRecord Prior = Seal(5, 7) with { Position = new(1, 1) };

    /// <summary>Replays a fully committed, partially committed, or uncommitted append run across a higher term.</summary>
    /// <param name="committedCount">The original seals committed before replacement.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(0)]
    [Arguments(1)]
    [Arguments(2)]
    public async Task RecoveredRunReturnsExactAppliedReceipts(int committedCount, CancellationToken token)
    {
        using var directory = new TempDirectory("grouped-empty-seals");
        HandoffStageRun batch;
        await using (var original = Open(directory))
        {
            await original.OpenSeededAsync(token);
            await AppendAsync(original, [Entry(Prior)], 0, 0, 0, token);
            await CommitAsync(original, 1, token);
            batch = await AppendRunAsync(original, token);
            await CommitAsync(original, 1UL + ulong.CreateChecked(committedCount), token);
            await AssertReceiptsAsync(original, batch, committedCount, 1, token);
            await AssertReceiptsAsync(original, batch, committedCount, 2, token);
        }

        await using var recovered = Open(directory);
        await recovered.OpenAsync(token);
        await ReplaceTailAsync(recovered, committedCount, token);
        await AssertReceiptsAsync(recovered, batch, committedCount, 3, token);
        await AssertRetriesAsync(recovered, committedCount, token);
    }

    /// <summary>The first request leads immediately, and queued requests respect item and byte limits.</summary>
    [Test]
    public async Task QueueBoundsAndGroupIsolation()
    {
        var queue = new HandoffCommitQueue<ReplicaTargetStageRecord, ReplicaTargetStageState?>();
        var (batch, firstOffset, leads) = queue.Join(First, Charge(First));
        _ = await Assert.That((batch != null, firstOffset, leads)).IsEqualTo((true, 0, true));
        for (var i = 1; i < HandoffCommitBounds.MaximumItems; i++)
        {
            var (sameBatch, offset, leadsNext) = queue.Join(Second, Charge(Second));
            _ = await Assert.That((ReferenceEquals(batch, sameBatch), offset, leadsNext)).IsEqualTo((true, i, false));
        }

        _ = await Assert.That(queue.Join(Second, Charge(Second)).Batch).IsNull();
        _ = await Assert.That(new HandoffCommitQueue<ReplicaTargetStageRecord, ReplicaTargetStageState?>().Join(Second, Charge(Second)).Leads).IsTrue();

        queue.Detach(batch!);
        var large = First with { Intent = First.Intent with { Upper = new HandoffBoundary("00", new string('a', HandoffCommitBounds.MaximumBytes - 512)) } };
        var bytes = Charge(large);
        _ = await Assert.That(queue.Join(large, bytes).Leads).IsTrue();
        _ = await Assert.That(queue.Join(large, bytes).Batch).IsNull();
        queue.Detach(batch!);
        _ = await Assert.That(queue.Join(large, bytes).Batch).IsNull();
    }

    /// <summary>Independent activations preserve their decision identity and applied boundary.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task ActivationRunKeepsSeparateDecisions(CancellationToken token)
    {
        using var directory = new TempDirectory("grouped-activations");
        await using var log = Open(directory);
        await log.OpenSeededAsync(token);
        var first = First with { Position = new(1, 1) };
        var second = Second with { Position = new(2, 1) };
        await AppendAsync(log, [Entry(first), Entry(second)], 0, 0, 0, token);
        await CommitAsync(log, 2, token);

        IFollowerLog durable = log;
        var a = await durable.ReadTargetStageAsync(first.Intent.Slot, 2, token);
        var b = await durable.ReadTargetStageAsync(second.Intent.Slot, 2, token);
        var activateA = Activation(first, 24);
        var activateB = Activation(second, 25);
        var run = new HandoffStageRun(5, new HandoffLogPosition(3, 2));
        var left = run.Prepare(0, activateA, a);
        _ = await Assert.That(run.Prepare(1, activateB with { SealedAt = new HandoffLogPosition(2, 2) }, b)).IsNull();
        var right = run.Prepare(2, activateB, b);
        var remote = activateA with { Payload = new byte[8].AsMemory(4, 0) };
        _ = await Assert.That(run.Prepare(3, remote, a)).IsNull();
        _ = await Assert.That(run.Prepare(4, remote with { ActivationDecisionIndex = 26 }, a)).IsNull();
        await AppendAsync(log, [left!.Value, right!.Value], 2, 1, 2, token);
        await CommitAsync(log, 4, token);

        _ = await Assert.That((await run.ReadResultsAsync(log, 2, token))[3]).IsNull();
        var appliedFirst = await run.ReadResultsAsync(log, 3, token);
        _ = await Assert.That(appliedFirst[3]?.LastPosition).IsEqualTo(new HandoffLogPosition(3, 2));
        _ = await Assert.That(appliedFirst[4]).IsNull();
        _ = await Assert.That(appliedFirst[0]?.ActivationDecisionIndex).IsEqualTo(24UL);
        _ = await Assert.That(appliedFirst[1]).IsNull();
        _ = await Assert.That(appliedFirst[2]).IsNull();
        var appliedAll = await run.ReadResultsAsync(log, 4, token);
        _ = await Assert.That(appliedAll[2]?.ActivationDecisionIndex).IsEqualTo(25UL);
        _ = await Assert.That(appliedAll[2]?.LastPosition).IsEqualTo(new HandoffLogPosition(4, 2));
    }

    /// <summary>The local path requires the source's exact applied generation and payload digest.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task LocalReadChecksGenerationAndDigest(CancellationToken token)
    {
        using var directory = new TempDirectory("local-handoff-copy");
        await using var log = Open(directory, Source);
        await log.OpenSeededAsync(token);
        byte[] bytes = [1, 5, 7];
        var chunk = First with { Action = ReplicaTargetStageAction.Chunk, Position = new(1, 1), Payload = bytes, Digest = null, SourceImage = true };
        var digest = ReplicaTargetStageDigest.Hash(bytes);
        var seal = First with
        {
            Position = new(2, 1),
            Sequence = 1,
            Digest = ReplicaTargetStageDigest.Extend(ReplicaTargetStageDigest.Empty, digest),
            SourceImage = true,
        };
        await AppendAsync(log, [Entry(chunk), Entry(seal)], 0, 0, 0, token);
        await CommitAsync(log, 2, token);

        var expected = LocalReadRequest(seal, seal.Position, digest);
        _ = await Assert.That((await LocalHandoffChunk.ReadAsync(log, expected, token)).IsEmpty).IsTrue();
        _ = await Assert.That((await log.AdvanceAppliedAsync(2, token)).Success).IsTrue();
        var verified = await LocalHandoffChunk.ReadAsync(log, expected, token);
        _ = await Assert.That(verified.Span.SequenceEqual(bytes)).IsTrue();
        var stale = LocalReadRequest(seal, new HandoffLogPosition(2, 2), digest);
        _ = await Assert.That((await LocalHandoffChunk.ReadAsync(log, stale, token)).IsEmpty).IsTrue();
        var different = LocalReadRequest(seal, seal.Position, ReplicaTargetStageDigest.Hash([8]));
        _ = await Assert.That((await LocalHandoffChunk.ReadAsync(log, different, token)).IsEmpty).IsTrue();
        var foreign = LocalReadRequest(seal with { ClusterId = Target }, seal.Position, digest);
        _ = await Assert.That((await LocalHandoffChunk.ReadAsync(log, foreign, token)).IsEmpty).IsTrue();

        IFollowerLog sourceLog = log;
        var image = (await sourceLog.ReadTargetStageAsync(seal.Intent.Slot, 2, token))!;
        var unavailablePage = image with { ChunkIndexes = [3UL] };
        var missing = await ReplicaHandoffImageReader.ReadReusableChunkAsync(log, unavailablePage, 0, (Cluster, true, digest), token);
        _ = await Assert.That(missing.IsEmpty).IsTrue();
        var wrongRole = await ReplicaHandoffImageReader.ReadReusableChunkAsync(log, image, 0, (Cluster, false, digest), token);
        _ = await Assert.That(wrongRole.IsEmpty).IsTrue();
    }

    /// <summary>The target must commit local bytes in its own WAL before they count after source deletion and a term change.</summary>
    /// <param name="committed">Whether the target successfully committed the chunk before the term changed.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ReusedBytesRecoverFromTargetWal(bool committed, CancellationToken token)
    {
        using var destination = new TempDirectory("local-handoff-destination");
        byte[] expected = [4, 2, 1];
        var digest = ReplicaTargetStageDigest.Hash(expected);
        var seal = First with { Position = new(2, 1), Sequence = 1, Digest = ReplicaTargetStageDigest.Extend(ReplicaTargetStageDigest.Empty, digest) };
        using (var origin = new TempDirectory("local-handoff-origin"))
        {
            await using var source = Open(origin, Source);
            await source.OpenSeededAsync(token);
            var chunk = seal with { Action = ReplicaTargetStageAction.Chunk, Position = new(1, 1), Payload = expected, Digest = null, Sequence = 0 };
            await AppendAsync(source, [Entry(chunk with { SourceImage = true }), Entry(seal with { SourceImage = true })], 0, 0, 0, token);
            await CommitAsync(source, 2, token);
            _ = await Assert.That((await source.AdvanceAppliedAsync(2, token)).Success).IsTrue();

            await using var target = Open(destination);
            await target.OpenSeededAsync(token);
            var local = await LocalHandoffChunk.ReadAsync(source, LocalReadRequest(seal, seal.Position, digest), token);
            _ = await Assert.That(local.Span.SequenceEqual(expected)).IsTrue();
            await AppendAsync(target, [Entry(chunk with { Payload = local })], 0, 0, 0, token);
            if (committed)
                await CommitAsync(target, 1, token);
        }

        await using var recovered = Open(destination);
        await recovered.OpenAsync(token);
        IFollowerLog log = recovered;
        var status = await log.GetStatusAsync(token);
        var stage = await log.ReadTargetStageAsync(seal.Intent.Slot, status.CommitIndex, token);
        _ = await Assert.That(HandoffStageRun.MatchingStage(stage, seal)).IsNull();
        var run = new HandoffStageRun(1, new(2, 2));
        var proposal = run.Prepare(0, seal, stage);
        _ = await Assert.That(proposal != null).IsEqualTo(committed);
        if (!committed)
            return;

        await AppendAsync(recovered, [proposal!.Value], 1, 1, 1, token);
        await CommitAsync(recovered, 2, token);
        _ = await Assert.That((await run.ReadResultsAsync(log, 1, token))[0]).IsNull();
        var receipt = (await run.ReadResultsAsync(log, 2, token))[0]!;
        var actual = await ReplicaHandoffImageReader.ReadChunkAsync(log, receipt, 0, token);
        _ = await Assert.That(receipt.Ready).IsEqualTo(new HandoffLogPosition(2, 2));
        _ = await Assert.That(actual.Span.SequenceEqual(expected)).IsTrue();
    }

    /// <summary>Delayed controls from the first transfer never retire the newer same-host return image.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task OldControlsKeepReturnedGeneration(CancellationToken token)
    {
        using var directory = new TempDirectory("local-handoff-return");
        var old = First with { Position = new(1, 1), SourceImage = true };
        var cleanup = Activation(old, 20) with { Position = new(2, 1), Action = ReplicaTargetStageAction.ReleaseSource };
        var returned = old.Intent with { Source = Target, Target = Source, Epoch = 2, ClaimIndex = 21, AttemptIndex = 22 };
        byte[] fresh = [42];
        var digest = ReplicaTargetStageDigest.Extend(ReplicaTargetStageDigest.Empty, ReplicaTargetStageDigest.Hash(fresh));
        var chunk = new ReplicaTargetStageRecord(1, Cluster, new(3, 2), ReplicaTargetStageAction.Chunk, returned, new(14, 2), Payload: fresh);
        var seal = chunk with { Position = new(4, 2), Action = ReplicaTargetStageAction.Seal, Sequence = 1, Digest = digest, Payload = default };
        await PersistReturnAsync(directory, old, cleanup, chunk, seal, token);

        await using var recovered = Open(directory, Source);
        await recovered.OpenAsync(token);
        var abort = old with { Position = new(5, 3), Action = ReplicaTargetStageAction.Abort, Digest = null, SourceFreeze = null, AbortIndex = 23 };
        var replay = cleanup with { Position = new(6, 3) };
        var activation = Activation(old, 20) with { Position = new(7, 3), SourceImage = false };
        await AppendAsync(recovered, [Entry(abort), Entry(replay), Entry(activation)], 4, 2, 4, token);
        await CommitAsync(recovered, 7, token);

        IFollowerLog log = recovered;
        var stage = (await log.ReadTargetStageAsync(returned.Slot, 7, token))!;
        var bytes = await ReplicaHandoffImageReader.ReadChunkAsync(log, stage, 0, token);
        _ = await Assert.That((stage.Intent, stage.IsTerminal)).IsEqualTo((returned, false));
        _ = await Assert.That(stage.Ready).IsEqualTo(seal.Position);
        _ = await Assert.That(bytes.Span.SequenceEqual(fresh)).IsTrue();
    }

    private static async Task PersistReturnAsync(
        string directory, ReplicaTargetStageRecord old, ReplicaTargetStageRecord cleanup, ReplicaTargetStageRecord chunk, ReplicaTargetStageRecord seal, CancellationToken token)
    {
        await using var log = Open(directory, Source);
        await log.OpenSeededAsync(token);
        await AppendAsync(log, [Entry(old), Entry(cleanup)], 0, 0, 0, token);
        await CommitAsync(log, 2, token);
        await AppendAsync(log, [Entry(chunk), Entry(seal)], 2, 1, 2, token);
        await CommitAsync(log, 4, token);
    }

    private static HandoffPeerRequest LocalReadRequest(ReplicaTargetStageRecord seal, HandoffLogPosition ready, string digest) =>
        new() { Cluster = seal.ClusterId, Intent = seal.Intent, Step = HandoffPeerStep.StageLocalChunk, Freeze = seal.SourceFreeze, Ready = ready, Digest = digest };

    private static ReplicaTargetStageRecord Activation(ReplicaTargetStageRecord seal, ulong decision) =>
        seal with { Action = ReplicaTargetStageAction.Activate, SealedAt = seal.Position, ActivationDecisionIndex = decision };

    private static async Task<HandoffStageRun> AppendRunAsync(FollowerLog log, CancellationToken token)
    {
        IFollowerLog committed = log;
        var batch = new HandoffStageRun(4, new HandoffLogPosition(2, 1));
        var first = batch.Prepare(0, First, null);
        var current = await committed.ReadTargetStageAsync(Stale.Intent.Slot, 1, token);
        _ = await Assert.That(batch.Prepare(1, Stale, current)).IsNull();
        var second = batch.Prepare(2, Second, null);
        _ = await Assert.That(batch.Prepare(3, First, null)).IsNull();
        _ = await Assert.That((first!.Value.LogIndex, second!.Value.LogIndex)).IsEqualTo((2UL, 3UL));
        await AppendAsync(log, [first.Value, second.Value], 1, 1, 1, token);
        return batch;
    }

    private static async Task ReplaceTailAsync(FollowerLog log, int committedCount, CancellationToken token)
    {
        if (committedCount == 2)
            return;

        var predecessor = 1UL + ulong.CreateChecked(committedCount);
        var replacements = new List<FollowerLogEntry>();
        if (committedCount == 0)
            replacements.Add(Entry(Seal(First.Intent.Slot, 20) with { Position = new(2, 2) }));

        replacements.Add(Entry(Second with { Position = new(3, 2) }));
        await AppendAsync(log, [.. replacements], predecessor, 1, predecessor, token);
        await CommitAsync(log, 3, token);
    }

    private static async Task AssertReceiptsAsync(FollowerLog log, HandoffStageRun batch, int committedCount, ulong applied, CancellationToken token)
    {
        var actual = await batch.ReadResultsAsync(log, applied, token);
        var first = EmptyIntervalTrace.SealReceipt((2, 1), committedCount > 0 ? (2UL, 1UL) : (2UL, 2UL), applied);
        var second = EmptyIntervalTrace.SealReceipt((3, 1), committedCount > 1 ? (3UL, 1UL) : (3UL, 2UL), applied);
        _ = await Assert.That(Position(actual[0])).IsEqualTo(first);
        _ = await Assert.That(actual[1]).IsNull();
        _ = await Assert.That(Position(actual[2])).IsEqualTo(second);
        _ = await Assert.That(Position(actual[3])).IsEqualTo(first);
    }

    private static async Task AssertRetriesAsync(IFollowerLog log, int committedCount, CancellationToken token)
    {
        var retry = new HandoffStageRun(2, new HandoffLogPosition(4, 2));
        var first = await log.ReadTargetStageAsync(First.Intent.Slot, 3, token);
        var second = await log.ReadTargetStageAsync(Second.Intent.Slot, 3, token);
        _ = await Assert.That(retry.Prepare(0, First, first)).IsNull();
        _ = await Assert.That(retry.Prepare(1, Second, second)).IsNull();
        var partial = await retry.ReadResultsAsync(log, 2, token);
        _ = await Assert.That(partial[1]).IsNull();
        var results = await retry.ReadResultsAsync(log, 3, token);
        _ = await Assert.That(Position(results[0])).IsEqualTo(EmptyIntervalTrace.SealReceipt((2, 1), committedCount > 0 ? (2UL, 1UL) : null, 3));
        var selected = committedCount > 1 ? (3UL, 1UL) : (3UL, 2UL);
        _ = await Assert.That(Position(results[1])).IsEqualTo(EmptyIntervalTrace.SealReceipt(selected, selected, 3));
    }

    private static (ulong Index, ulong Term)? Position(ReplicaTargetStageState? state) =>
        state?.Ready is { } ready ? (ready.Index, ready.Term) : null;

    private static async Task AppendAsync(
        FollowerLog log, FollowerLogEntry[] entries, ulong predecessor, ulong previousTerm, ulong committed, CancellationToken token)
    {
        var term = entries[0].Term;
        var request = new FollowerLogAppendRequest($"term-{term}", term, predecessor, previousTerm, committed, entries);
        _ = await Assert.That((await log.AppendAsync(request, token)).Success).IsTrue();
    }

    private static async Task CommitAsync(FollowerLog log, ulong index, CancellationToken token) =>
        _ = await Assert.That((await log.AdvanceCommitAsync(index, token)).Success).IsTrue();

    private static FollowerLogEntry Entry(ReplicaTargetStageRecord command) =>
        new(command.Position.Index, command.Position.Term, ReplicaTargetStageCodec.Encode(command));

    private static ReplicaTargetStageRecord Seal(int slot, ulong attempt) =>
        new(1, Cluster, default, ReplicaTargetStageAction.Seal, new HandoffInterval(slot, Source, Target, 1, 3, attempt, null, null), new HandoffLogPosition(1, 1), Digest: ReplicaTargetStageDigest.Empty);

    private static int Charge(ReplicaTargetStageRecord command) =>
        HandoffCommitBounds.Charge(command.Intent.Lower, command.Intent.Upper);

    private static FollowerLog Open(string directory, Guid? participant = null)
    {
        var group = (participant ?? Target).ToString("N");
        return new FollowerLog(directory, group, GroupComposition.Create(group), NullLogger<FollowerLog>.Instance, TimeProvider.System);
    }
}
