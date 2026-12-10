using System;
using System.Collections.Immutable;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.TestKit.Replication;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Cluster.Replication;

/// <summary>Exercises the source fences in a real group WAL and compacted snapshot.</summary>
public sealed class ReplicaSourceHandoffTests
{
    private static readonly Guid Cluster = new(1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
    private static readonly Guid Source = new(2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
    private static readonly Guid Target = new(3, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
    private static readonly HandoffBoundary Cut = new("64656661756c74", "6d");

    /// <summary>The new source remains fenced after compaction, and a delayed abort cannot release its interval.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task CompactedAbortFencesDelayedFreeze(CancellationToken token)
    {
        using var directory = new TempDirectory("source-fence-compaction");
        var first = new HandoffInterval(5, Source, Target, 1, 9, 10, null, Cut);
        var second = first with { AttemptIndex = 12 };
        await using (var written = Open(directory))
        {
            await written.OpenSeededAsync(token);
            await AppendAsync(written, Freeze(first, 1, 2), token);
            _ = await written.AdvanceCommitAsync(1, token);
            _ = await Assert.That((await ReadAsync(written, 1, token))[0].Frozen!.Intent).IsEqualTo(first);
            await AppendAsync(written, Abort(first, 2, 2), token);
            await CompactAsync(written, 2, token);
        }

        await using var reopened = Open(directory);
        await reopened.OpenAsync(token);
        var restored = (await ReadAsync(reopened, 2, token))[0];
        _ = await Assert.That(restored.Frozen).IsNull();
        _ = await Assert.That(restored.AttemptIndex).IsEqualTo(first.AttemptIndex);
        await AppendAsync(reopened, Freeze(first, 3, 3), token);
        _ = await reopened.AdvanceCommitAsync(3, token);
        _ = await Assert.That((await ReadAsync(reopened, 3, token))[0]).IsEqualTo(restored);

        await AppendAsync(reopened, Freeze(second, 4, 3), token);
        await AppendAsync(reopened, Abort(first, 5, 3), token);
        _ = await reopened.AdvanceCommitAsync(5, token);
        var frozen = (await ReadAsync(reopened, 5, token))[0];
        _ = await Assert.That(frozen.Frozen!.Position).IsEqualTo(new HandoffLogPosition(4, 3));
        _ = await Assert.That(frozen.Frozen.Intent).IsEqualTo(second);
    }

    /// <summary>Retirement needs the recorded source freeze position and a later target activation; it retains the old fence.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task RetirementNeedsMatchingFreeze(CancellationToken token)
    {
        using var directory = new TempDirectory("source-fence-retirement");
        var claim = new HandoffInterval(5, Source, Target, 2, 9, 10, null, Cut);
        var freeze = Freeze(claim, 1, 2);
        await using (var written = Open(directory))
        {
            await written.OpenSeededAsync(token);
            await AppendAsync(written, freeze, token);
            var retire = new ReplicaSourceHandoffRecord(1, Cluster, new(2, 2), ReplicaSourceHandoffAction.Retire, claim, 11, new(1, 3), new(90, 4), new(91, 4));
            await AppendAsync(written, retire, token);
            _ = await written.AdvanceCommitAsync(2, token);
            _ = await Assert.That((await ReadAsync(written, 2, token))[0].Frozen!.Position).IsEqualTo(freeze.Position);

            await AppendAsync(written, retire with { Position = new(3, 2), Freeze = freeze.Position }, token);
            await CompactAsync(written, 3, token);
        }

        await using var reopened = Open(directory);
        await reopened.OpenAsync(token);
        var retired = (await ReadAsync(reopened, 3, token))[0];
        _ = await Assert.That(retired.Frozen).IsNull();
        _ = await Assert.That(retired.RetiredUpper).IsEqualTo(Cut);
        _ = await Assert.That(retired.RetiredAll).IsFalse();
        _ = await Assert.That(retired.Epoch).IsEqualTo(2UL);
    }

    private static FollowerLog Open(string directory)
    {
        var group = Source.ToString("N");
        return new FollowerLog(directory, group, GroupComposition.Create(group), NullLogger<FollowerLog>.Instance, TimeProvider.System);
    }

    private static ReplicaSourceHandoffRecord Freeze(HandoffInterval intent, ulong index, ulong term) =>
        new(1, Cluster, new(index, term), ReplicaSourceHandoffAction.Freeze, intent);

    private static ReplicaSourceHandoffRecord Abort(HandoffInterval intent, ulong index, ulong term) =>
        new(1, Cluster, new(index, term), ReplicaSourceHandoffAction.Abort, intent, intent.AttemptIndex + 1);

    private static async Task AppendAsync(FollowerLog log, ReplicaSourceHandoffRecord record, CancellationToken token)
    {
        var status = await log.GetStatusAsync(token);
        var entry = new FollowerLogEntry(record.Position.Index, record.Position.Term, ReplicaSourceHandoffCodec.Encode(record));
        var policy = new ReplicaEntryPolicy(Cluster);
        _ = await Assert.That(policy.IsWellFormed(log.GroupId, in entry)).IsTrue();
        _ = await Assert.That(policy.IsWellFormed(Target.ToString("N"), in entry)).IsFalse();
        var append = new FollowerLogAppendRequest("n1", entry.Term, status.LastLogIndex, status.LastLogTerm, status.CommitIndex, new[] { entry });
        _ = await Assert.That((await log.AppendAsync(append, token)).Success).IsTrue();
    }

    private static async Task CompactAsync(FollowerLog log, ulong through, CancellationToken token)
    {
        _ = await Assert.That((await log.AdvanceCommitAsync(through, token)).Success).IsTrue();
        _ = await Assert.That((await log.AdvanceAppliedAsync(through, token)).Success).IsTrue();
        _ = await Assert.That(await log.CompactThroughAsync(through, token)).IsEqualTo(GroupCompactionOutcome.Compacted);
    }

    private static ValueTask<ImmutableArray<ReplicaSourceHandoffSlot>> ReadAsync(IFollowerLog log, ulong index, CancellationToken token) =>
        log.ReadSourceFencesAsync(index, token);
}
