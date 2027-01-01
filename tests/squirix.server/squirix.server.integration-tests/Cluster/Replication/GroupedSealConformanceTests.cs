using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.ProtocolModel;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.TestKit.Replication;
using Squirix.Transport.Wire;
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
    private static readonly RangeTransferRecord First = Seal(4, 8);
    private static readonly RangeTransferRecord Second = Seal(6, 9);
    private static readonly RangeTransferRecord Prior = Seal(5, 7) with { Position = new HandoffLogPosition(1, 1), Seal = new HandoffLogPosition(1, 1) };

    /// <summary>Prior seals, retry receipts and conflicting decisions remain independent in one append.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task ActivationRunKeepsSeparateDecisions(CancellationToken token)
    {
        using var directory = new TempDirectory("range-controls");
        await using var log = Open(directory);
        await log.OpenSeededAsync(token);
        var a = First with { Position = new HandoffLogPosition(1, 1), Seal = new HandoffLogPosition(1, 1) };
        var b = Second with { Position = new HandoffLogPosition(2, 1), Seal = new HandoffLogPosition(2, 1) };
        await AppendAsync(log, [Entry(a), Entry(b)], 0, 0, 0, token);
        await CommitAsync(log, 2, token);
        var batch = new RangeControlRun(5, await ReplayAsync(log, token), new HandoffLogPosition(3, 2));
        var left = a with { Position = default, Step = RangeTransferStep.Activate, Decision = new HandoffLogPosition(24, 4) };
        var right = b with { Position = default, Step = RangeTransferStep.Activate, Decision = new HandoffLogPosition(25, 4) };
        var first = batch.Prepare(0, new RangeControlRun.Request(left, 2), Allow);
        _ = await Assert.That(batch.Prepare(1, new RangeControlRun.Request(right with { Seal = new HandoffLogPosition(2, 2) }, 2), Allow)).IsNull();
        var second = batch.Prepare(2, new RangeControlRun.Request(right, 2), Allow);
        _ = await Assert.That(batch.Prepare(3, new RangeControlRun.Request(left, 2), Allow)).IsNull();
        _ = await Assert.That(batch.Prepare(4, new RangeControlRun.Request(left with { Decision = new HandoffLogPosition(26, 4) }, 2), Allow)).IsNull();
        await AppendAsync(log, [first!.Value, second!.Value], 2, 1, 2, token);
        await CommitAsync(log, 4, token);
        var history = await ReplayAsync(log, token);
        _ = await Assert.That(batch.Results(history, 2)[3]).IsNull();
        var partial = batch.Results(history, 3);
        _ = await Assert.That(partial[0]?.Decision).IsEqualTo(left.Decision);
        _ = await Assert.That(partial[1]).IsNull();
        _ = await Assert.That(partial[2]).IsNull();
        _ = await Assert.That(partial[3]?.Position).IsEqualTo(new HandoffLogPosition(3, 2));
        _ = await Assert.That(partial[4]).IsNull();
        var all = batch.Results(history, 4);
        _ = await Assert.That(all[2]?.Decision).IsEqualTo(right.Decision);
        _ = await Assert.That(all[2]?.Position).IsEqualTo(new HandoffLogPosition(4, 2));
    }

    /// <summary>Local bytes are reusable only with the exact generation, role, digest and complete payload.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task LocalReadChecksGenerationAndDigest(CancellationToken token)
    {
        byte[] bytes = [4, 5, 6];
        var hash = ReplicaTargetStageDigest.Hash(bytes);
        var expected = new RangeTransferManifest(First.Identity, First.Freeze, 3, 1, ReplicaTargetStageDigest.Extend(ReplicaTargetStageDigest.Empty, hash));
        await using var stream = new MemoryStream(bytes);
        _ = await Assert.That(await RangeTransferChunks.CanReuseAsync(expected, expected, stream, token)).IsTrue();
        foreach (var mixed in new[]
                 {
                     expected with { Freeze = new HandoffLogPosition(1, 2) },
                     expected with { Digest = ReplicaTargetStageDigest.Empty },
                     expected with { Identity = Second.Identity },
                     expected with { Identity = First.Identity with { Target = Source } },
                 })
            _ = await Assert.That(await RangeTransferChunks.CanReuseAsync(expected, mixed, stream, token)).IsFalse();

        bytes[1]++;
        _ = await Assert.That(await RangeTransferChunks.CanReuseAsync(expected, expected, stream, token)).IsFalse();
        stream.SetLength(0);
        _ = await Assert.That(await RangeTransferChunks.CanReuseAsync(expected, expected, stream, token)).IsFalse();
    }

    /// <summary>Delayed messages for a retired generation cannot invalidate the returned image.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task OldControlsKeepReturnedGeneration(CancellationToken token)
    {
        using var directory = new TempDirectory("range-return");
        var origin = First.Identity with { Parent = First.Identity.Parent with { Owner = Target }, Target = Source };
        var freeze = new RangeTransferRecord(origin, new HandoffLogPosition(1, 1), RangeTransferStep.Freeze, new HandoffLogPosition(1, 1), 0, ReplicaTargetStageDigest.Empty);
        var retire = freeze with
        {
            Position = new HandoffLogPosition(2, 1),
            Step = RangeTransferStep.Retire,
            Decision = new HandoffLogPosition(9, 2),
            Seal = new HandoffLogPosition(8, 1),
            Publication = new HandoffLogPosition(10, 2),
        };
        var returned = First.Identity with { Plan = Guid.NewGuid(), Attempt = Guid.NewGuid(), Parent = First.Identity.Parent with { Id = Guid.NewGuid(), Epoch = 2 } };
        byte[] fresh = [42];
        var chunk = new RangeTransferRecord(
            returned,
            new HandoffLogPosition(3, 2),
            RangeTransferStep.Chunk,
            new HandoffLogPosition(14, 2),
            0,
            ReplicaTargetStageDigest.Hash(fresh),
            fresh);
        var seal = new RangeTransferRecord(
            returned,
            new HandoffLogPosition(4, 2),
            RangeTransferStep.Seal,
            chunk.Freeze,
            1,
            ReplicaTargetStageDigest.Extend(ReplicaTargetStageDigest.Empty, chunk.Digest),
            Seal: new HandoffLogPosition(4, 2));
        await using (var target = Open(directory))
        {
            await target.OpenSeededAsync(token);
            await AppendAsync(target, [Entry(freeze), Entry(retire)], 0, 0, 0, token);
            await CommitAsync(target, 2, token);
            await AppendAsync(target, [Entry(chunk), Entry(seal)], 2, 1, 2, token);
            await CommitAsync(target, 4, token);
        }

        await using var recovered = Open(directory);
        await recovered.OpenAsync(token);
        var replay = await ReplayAsync(recovered, token);
        foreach (var stale in new[]
                 {
                     freeze with { Step = RangeTransferStep.ReleaseFence, Position = new HandoffLogPosition(5, 3), Decision = new HandoffLogPosition(23, 4) },
                     retire with { Position = new HandoffLogPosition(5, 3) },
                     First with
                     {
                         Step = RangeTransferStep.Activate, Position = new HandoffLogPosition(5, 3), Decision = new HandoffLogPosition(9, 2),
                         Seal = new HandoffLogPosition(1, 1),
                     },
                 })
            _ = NodeExceptionAssert.For<InvalidDataException>().Throws((replay, stale), static state => state.replay.Append(state.stale.Encode(), state.stale.Position));

        _ = await Assert.That(replay.Latest(returned.Attempt)).IsEqualTo(seal);
        _ = await Assert.That(replay.Latest(origin.Attempt)).IsEqualTo(retire);
        var activation = seal with { Step = RangeTransferStep.Activate, Position = new HandoffLogPosition(5, 3), Decision = new HandoffLogPosition(22, 4) };
        await using var local = await RangeParticipantStage.OpenAsync(recovered, activation, token);
        _ = await Assert.That(local.ReadByte()).IsEqualTo(42);
        _ = await Assert.That(local.ReadByte()).IsEqualTo(-1);
    }

    /// <summary>The first request leads immediately, and queued requests respect item and byte limits.</summary>
    [Test]
    public async Task QueueBoundsAndGroupIsolation()
    {
        var queue = new HandoffCommitQueue<RangeControlRun.Request, RangeTransferRecord?>();
        var (batch, firstOffset, leads) = queue.Join(new RangeControlRun.Request(First, 1), Charge(First));
        _ = await Assert.That((batch != null, firstOffset, leads)).IsEqualTo((true, 0, true));
        for (var i = 1; i < HandoffCommitBounds.MaximumItems; i++)
        {
            var (sameBatch, offset, leadsNext) = queue.Join(new RangeControlRun.Request(Second, 1), Charge(Second));
            _ = await Assert.That((ReferenceEquals(batch, sameBatch), offset, leadsNext)).IsEqualTo((true, i, false));
        }

        _ = await Assert.That(queue.Join(new RangeControlRun.Request(Second, 1), Charge(Second)).Batch).IsNull();
        _ = await Assert.That(new HandoffCommitQueue<RangeControlRun.Request, RangeTransferRecord?>().Join(new RangeControlRun.Request(Second, 1), Charge(Second)).Leads).IsTrue();

        queue.Detach(batch!);
        var large = First with { Identity = First.Identity with { Through = new HandoffBoundary("00", new string('a', HandoffCommitBounds.MaximumBytes - 512)) } };
        var bytes = Charge(large);
        _ = await Assert.That(queue.Join(new RangeControlRun.Request(large, 1), bytes).Leads).IsTrue();
        _ = await Assert.That(queue.Join(new RangeControlRun.Request(large, 1), bytes).Batch).IsNull();
        queue.Detach(batch!);
        _ = await Assert.That(queue.Join(new RangeControlRun.Request(large, 1), bytes).Batch).IsNull();
    }

    /// <summary>A committed prefix may survive even when a new term reuses the same indices.</summary>
    /// <param name="committedCount">The number of committed records.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(0)]
    [Arguments(1)]
    [Arguments(2)]
    public async Task RecoveredRunReturnsExactAppliedReceipts(int committedCount, CancellationToken token)
    {
        using var directory = new TempDirectory("range-seals");
        RangeControlRun run;
        var committed = 1UL + ulong.CreateChecked(committedCount);
        await using (var original = Open(directory))
        {
            await original.OpenSeededAsync(token);
            await AppendAsync(original, [Entry(Prior)], 0, 0, 0, token);
            await CommitAsync(original, 1, token);
            run = new RangeControlRun(5, await ReplayAsync(original, token), new HandoffLogPosition(2, 1));
            var first = run.Prepare(0, new RangeControlRun.Request(First, 1), Allow);
            _ = await Assert.That(run.Prepare(1, new RangeControlRun.Request(Seal(5, 6), 1), Allow)).IsNull();
            var second = run.Prepare(2, new RangeControlRun.Request(Second, 1), Allow);
            _ = await Assert.That(run.Prepare(3, new RangeControlRun.Request(First, 1), Allow)).IsNull();
            _ = await Assert.That(run.Prepare(4, new RangeControlRun.Request(First, 2), Allow)).IsNull();
            _ = await Assert.That((first!.Value.LogIndex, second!.Value.LogIndex)).IsEqualTo((2UL, 3UL));
            await AppendAsync(original, [first.Value, second.Value], 1, 1, 1, token);
            if (committed > 1)
                await CommitAsync(original, committed, token);
            var prefix = await ReplayAsync(original, token);
            await VerifyAsync(run, committedCount, prefix, 1);
            await VerifyAsync(run, committedCount, prefix, 2);
        }

        await using var recovered = Open(directory);
        await recovered.OpenAsync(token);
        if (committed < 3)
        {
            var tail = new List<FollowerLogEntry>();
            if (committed == 1)
                tail.Add(Entry(Seal(4, 20) with { Position = new HandoffLogPosition(2, 2), Seal = new HandoffLogPosition(2, 2) }));
            tail.Add(Entry(Second with { Position = new HandoffLogPosition(3, 2), Seal = new HandoffLogPosition(3, 2) }));
            await AppendAsync(recovered, [.. tail], committed, 1, committed, token);
            await CommitAsync(recovered, 3, token);
        }

        var replay = await ReplayAsync(recovered, token);
        await VerifyAsync(run, committedCount, replay, 3);
        var retry = new RangeControlRun(2, replay.Fork(), new HandoffLogPosition(4, 2));
        _ = await Assert.That(retry.Prepare(0, new RangeControlRun.Request(First, 2), Allow)).IsNull();
        _ = await Assert.That(retry.Prepare(1, new RangeControlRun.Request(Second, 2), Allow)).IsNull();
        _ = await Assert.That(retry.Results(replay, 2)[1]).IsNull();
        var receipts = retry.Results(replay, 3);
        _ = await Assert.That(Position(receipts[0])).IsEqualTo(EmptyIntervalTrace.SealReceipt((2, 1), committedCount > 0 ? (2UL, 1UL) : null, 3));
        var selected = committedCount > 1 ? (3UL, 1UL) : (3UL, 2UL);
        _ = await Assert.That(Position(receipts[1])).IsEqualTo(EmptyIntervalTrace.SealReceipt(selected, selected, 3));
    }

    /// <summary>Only a committed target chunk may survive a restart without the original local bytes.</summary>
    /// <param name="committed">Whether the operation committed before recovery.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ReusedBytesRecoverFromTargetWal(bool committed, CancellationToken token)
    {
        using var directory = new TempDirectory("range-local-wal");
        byte[] bytes = [40, 41, 42];
        var chunk = First with { Step = RangeTransferStep.Chunk, Position = new HandoffLogPosition(1, 1), Digest = ReplicaTargetStageDigest.Hash(bytes), Chunk = bytes };
        var seal = First with
        {
            Position = new HandoffLogPosition(2, 2),
            Seal = new HandoffLogPosition(2, 2),
            Sequence = 1,
            Digest = ReplicaTargetStageDigest.Extend(ReplicaTargetStageDigest.Empty, chunk.Digest),
        };
        await using (var target = Open(directory))
        {
            await target.OpenSeededAsync(token);
            await AppendAsync(target, [Entry(chunk)], 0, 0, 0, token);
            if (committed)
                await CommitAsync(target, 1, token);
        }

        Array.Clear(bytes);
        await using var recovered = Open(directory);
        await recovered.OpenAsync(token);
        var replay = await ReplayAsync(recovered, token);
        var activation = seal with { Step = RangeTransferStep.Activate, Position = new HandoffLogPosition(3, 2), Decision = new HandoffLogPosition(20, 3) };
        if (!committed)
        {
            _ = await Assert.That(replay.Latest(chunk.Identity.Attempt)).IsNull();
            _ = NodeExceptionAssert.For<InvalidDataException>().Throws((replay, seal), static state => state.replay.Append(state.seal.Encode(), state.seal.Position));
            var open = RangeParticipantStage.OpenAsync(recovered, activation, token);
            _ = await NodeAsyncAssert.ThrowsAsync<InvalidDataException>(open, TimeSpan.FromSeconds(5), TimeProvider.System, token);
            return;
        }

        _ = await Assert.That(replay.Latest(chunk.Identity.Attempt)?.Digest).IsEqualTo(seal.Digest);
        await AppendAsync(recovered, [Entry(seal)], 1, 1, 1, token);
        await CommitAsync(recovered, 2, token);
        _ = await Assert.That((await ReplayAsync(recovered, token)).Latest(chunk.Identity.Attempt)).IsEqualTo(seal);
        await using var local = await RangeParticipantStage.OpenAsync(recovered, activation, token);
        var value = GC.AllocateArray<byte>(3);
        await local.ReadExactlyAsync(value, token);
        _ = await Assert.That(value.AsSpan().SequenceEqual(new byte[] { 40, 41, 42 })).IsTrue();
    }

    private static bool Allow(RangeTransferRecord record) => record.Group == Target;

    private static async Task AppendAsync(FollowerLog log, FollowerLogEntry[] entries, ulong predecessor, ulong previousTerm, ulong committed, CancellationToken token)
    {
        var term = entries[0].Term;
        var request = new FollowerLogAppendRequest($"term-{term}", term, predecessor, previousTerm, committed, entries);
        _ = await Assert.That((await log.AppendAsync(request, token)).Success).IsTrue();
    }

    private static int Charge(RangeTransferRecord command) => HandoffCommitBounds.Charge(command.Identity.After, command.Identity.Through);

    private static async Task CommitAsync(FollowerLog log, ulong index, CancellationToken token) =>
        _ = await Assert.That((await log.AdvanceCommitAsync(index, token)).Success).IsTrue();

    private static FollowerLogEntry Entry(RangeTransferRecord record) => new(record.Position.Index, record.Position.Term, record.Encode());

    private static FollowerLog Open(string directory)
    {
        var group = Target.ToString("N");
        return new FollowerLog(
            directory,
            group,
            GroupComposition.Create(group),
            NullLogger<FollowerLog>.Instance,
            new FollowerLogOptions { TimeProvider = TimeProvider.System, ShutdownTimeProvider = TimeProvider.System },
            Cluster);
    }

    private static (ulong Index, ulong Term)? Position(RangeTransferRecord? record) => record?.Seal is { } ready ? (ready.Index, ready.Term) : null;

    private static async Task<RangeTransferReplay> ReplayAsync(FollowerLog log, CancellationToken token)
    {
        var replay = new RangeTransferReplay(Cluster, Target, 1);
        var status = await log.GetStatusAsync(token);
        for (ulong i = 1; i <= status.CommitIndex; i++)
        {
            var item = (await log.ReadEntriesAsync(i, 1, token)).Entries[0];
            replay.Append(item.PayloadSpan, new HandoffLogPosition(item.LogIndex, item.Term));
        }

        return replay;
    }

    private static RangeTransferRecord Seal(int start, int attempt)
    {
        var parent = new RangeRoute(new Guid(start + 100, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0), ulong.CreateChecked(start), ulong.CreateChecked(start) + 1, Source, 1);
        var id = new RangeTransferIdentity(
            Cluster,
            new Guid(start + 200, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0),
            new Guid(attempt, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0),
            parent,
            parent.Start,
            parent.End,
            Target,
            1,
            1,
            null,
            null);
        return new RangeTransferRecord(id, default, RangeTransferStep.Seal, new HandoffLogPosition(1, 1), 0, ReplicaTargetStageDigest.Empty);
    }

    private static async Task VerifyAsync(RangeControlRun run, int committedCount, RangeTransferReplay history, ulong applied)
    {
        var actual = run.Results(history, applied);
        var a = EmptyIntervalTrace.SealReceipt((2, 1), committedCount > 0 ? (2UL, 1UL) : null, applied);
        var b = EmptyIntervalTrace.SealReceipt((3, 1), committedCount > 1 ? (3UL, 1UL) : null, applied);
        _ = await Assert.That(Position(actual[0])).IsEqualTo(a);
        _ = await Assert.That(actual[1]).IsNull();
        _ = await Assert.That(Position(actual[2])).IsEqualTo(b);
        _ = await Assert.That(Position(actual[3])).IsEqualTo(a);
        _ = await Assert.That(actual[4]).IsNull();
    }
}
