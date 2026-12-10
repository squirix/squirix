using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.ProtocolModel;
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
        HandoffSealRun batch;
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
        var queue = new HandoffSealQueue();
        var (batch, firstOffset, leads) = queue.Join(First, HandoffSealQueue.Charge(First));
        _ = await Assert.That((batch != null, firstOffset, leads)).IsEqualTo((true, 0, true));
        for (var i = 1; i < HandoffSealQueue.MaximumItems; i++)
        {
            var (sameBatch, offset, leadsNext) = queue.Join(Second, HandoffSealQueue.Charge(Second));
            _ = await Assert.That((ReferenceEquals(batch, sameBatch), offset, leadsNext)).IsEqualTo((true, i, false));
        }

        _ = await Assert.That(queue.Join(Second, HandoffSealQueue.Charge(Second)).Batch).IsNull();
        _ = await Assert.That(new HandoffSealQueue().Join(Second, HandoffSealQueue.Charge(Second)).Leads).IsTrue();

        queue.Detach(batch!);
        var large = First with { Intent = First.Intent with { Upper = new HandoffBoundary("00", new string('a', HandoffSealQueue.MaximumBytes - 512)) } };
        var bytes = HandoffSealQueue.Charge(large);
        _ = await Assert.That(queue.Join(large, bytes).Leads).IsTrue();
        _ = await Assert.That(queue.Join(large, bytes).Batch).IsNull();
        queue.Detach(batch!);
        _ = await Assert.That(queue.Join(large, bytes).Batch).IsNull();
    }

    private static async Task<HandoffSealRun> AppendRunAsync(FollowerLog log, CancellationToken token)
    {
        IFollowerLog committed = log;
        var batch = new HandoffSealRun(4, new HandoffLogPosition(2, 1));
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

    private static async Task AssertReceiptsAsync(FollowerLog log, HandoffSealRun batch, int committedCount, ulong applied, CancellationToken token)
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
        var retry = new HandoffSealRun(2, new HandoffLogPosition(4, 2));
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

    private static FollowerLog Open(string directory)
    {
        var group = Target.ToString("N");
        return new FollowerLog(directory, group, GroupComposition.Create(group), NullLogger<FollowerLog>.Instance, TimeProvider.System);
    }
}
