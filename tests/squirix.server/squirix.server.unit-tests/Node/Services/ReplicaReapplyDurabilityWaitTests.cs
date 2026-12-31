using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Errors;
using Squirix.Server.Node.App;
using Squirix.Server.Node.App.Decorators;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Journaling.Ready;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using TUnit.Mocks.Arguments;
using TUnit.Mocks.Generated;
using static Squirix.Server.UnitTests.Node.Services.ReplicaOwnerTestKit;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>
/// The leader re-applies committed replica entries to a journaled local cache without waiting for the flush of each entry's own node journal
/// frame, and the durable applied index still advances only behind the node journal durability barrier.
/// </summary>
[Immutable]
public sealed class ReplicaReapplyDurabilityWaitTests : IsolatedStorageTestBase
{
    private static readonly TimeSpan StallTimeout = TimeSpan.FromSeconds(10);

    /// <summary>The durable applied index stays behind a stalled node journal flush and reaches the applied entries once the flush completes.</summary>
    /// <param name="groupCommit">Whether journal group commit is enabled.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task FlushAppliedWaitsForStalledFlush(bool groupCommit, CancellationToken cancellationToken)
    {
        await using var journal = await CreateWarmJournalAsync(groupCommit, cancellationToken);
        var memory = new StubCache();
        var local = CreateJournaledCache(journal, memory);
        await using var registry = await OpenRegistryAsync(GroupDir(), cancellationToken);
        await using var committer = CreateCommitter(registry, new ScriptedGateway(), local, NullLogger<ReplicaGroupCommitter>.Instance);
        journal.Writer.Flush.Arm();
        FlushState stalled;
        FlushState flushed;
        string frames;
        try
        {
            await WriteAsync(committer, ["k1", "k2", "k3"], cancellationToken);
            var flush = committer.FlushAppliedAsync(journal.Journal, cancellationToken);
            await journal.Writer.Flush.Entered.WaitAsync(StallTimeout, TimeProvider.System, cancellationToken);
            stalled = new FlushState(flush.IsCompleted, (await StatusAsync(registry, cancellationToken)).LastAppliedIndex);
            journal.Writer.Flush.Release();
            await flush.WaitAsync(StallTimeout, TimeProvider.System, cancellationToken);
            flushed = new FlushState(flush.IsCompleted, (await StatusAsync(registry, cancellationToken)).LastAppliedIndex);
            frames = journal.ReadPutKeys(cancellationToken);
        }
        finally
        {
            journal.Writer.ReleaseAll();
        }

        _ = await Assert.That(stalled).IsEqualTo(new FlushState(false, 0UL));
        _ = await Assert.That(flushed).IsEqualTo(new FlushState(true, 3UL));
        _ = await Assert.That(frames).IsEqualTo(
            StallableJournal.Describe(
                [new CacheKey("cache", "k1").ToString(), new CacheKey("cache", "k2").ToString(), new CacheKey("cache", "k3").ToString(), CacheKey.Default("w").ToString()]));
        await SequenceAssert.EqualAsync(["k1", "k2", "k3"], memory.Applied.ToArray(), StringComparer.Ordinal);
    }

    /// <summary>The retained entry a later write applies on behalf of the earlier one does not wait for its node journal flush either.</summary>
    /// <param name="groupCommit">Whether journal group commit is enabled.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ForeignApplyDoesNotWaitForFlush(bool groupCommit, CancellationToken cancellationToken)
    {
        await using var journal = await CreateWarmJournalAsync(groupCommit, cancellationToken);
        var memory = new StubCache();
        var journaled = CreateJournaledCache(journal, memory);
        var failing = 1;
        var flaky = TestDoubles.CreateCacheWithEntryWriteOverloads<StoredValue>();
        _ = flaky.SetEntryAsync(Arg.Any<string>(), Arg.Any<CacheKey>(), Arg.Any<NodeCacheEntry<StoredValue>>(), Arg.Any<CancellationToken>(), Arg.Any<ICacheRequestContext?>())
                 .ReturnsAsync((operationId, cacheKey, entry, token, _) => Interlocked.Exchange(ref failing, 0) == 1
                      ? ValueTask.FromException(new IOException("Injected memory apply failure after the majority."))
                      : journaled.SetEntryAsync(operationId, cacheKey, entry, null, (true, null), token));
        await using var registry = await OpenRegistryAsync(GroupDir(), cancellationToken);
        await using var committer = CreateCommitter(registry, new ScriptedGateway(), flaky.Object, NullLogger<ReplicaGroupCommitter>.Instance);
        journal.Writer.Flush.Arm();
        var beforeFlush = journal.Journal.NextSequence;
        var first = await NodeAsyncAssert.ThrowsAsync<SquirixException>(
            committer.CommitSetAsync(NewOperationId(), "cache", "k1", Entry("k1"), cancellationToken),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);
        try
        {
            await committer.CommitSetAsync(NewOperationId(), "cache", "k2", Entry("k2"), cancellationToken).WaitAsync(StallTimeout, TimeProvider.System, cancellationToken);
            await journal.Writer.Flush.Entered.WaitAsync(StallTimeout, TimeProvider.System, cancellationToken);
            _ = await Assert.That(journal.Journal.NextSequence).IsEqualTo(beforeFlush);
        }
        finally
        {
            journal.Writer.ReleaseAll();
        }

        _ = await Assert.That(first.Code).IsEqualTo(SquirixErrorCode.CommitOutcomeUnknown);
        await SequenceAssert.EqualAsync(["k1", "k2"], memory.Applied.ToArray(), StringComparer.Ordinal);
    }

    /// <summary>Re-applying committed entries on a journaled cache completes while the node journal flush is stalled, and memory holds every entry.</summary>
    /// <param name="groupCommit">Whether journal group commit is enabled.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ReapplyDoesNotWaitForFlush(bool groupCommit, CancellationToken cancellationToken)
    {
        await using var journal = await CreateWarmJournalAsync(groupCommit, cancellationToken);
        var memory = new StubCache();
        var applier = new ReplicaGroupApplier(CreateJournaledCache(journal, memory), NullLogger.Instance);
        var factory = new ReplicaMutationFactory(new StubCache(), "n1", 1UL, TimeProvider.System, NullLogger.Instance);
        byte[][] payloads =
        [
            factory.PrepareSet(NewOperationId(), "cache", "k1", Entry("k1"), 1UL).CanonicalPayload.ToArray(),
            factory.PrepareSet(NewOperationId(), "cache", "k2", Entry("k2"), 2UL).CanonicalPayload.ToArray(),
            factory.PrepareSet(NewOperationId(), "cache", "k3", Entry("k3"), 3UL).CanonicalPayload.ToArray(),
        ];
        journal.Writer.Flush.Arm();
        var beforeFlush = journal.Journal.NextSequence;
        try
        {
            await ReapplyAsync(applier, payloads, cancellationToken).WaitAsync(StallTimeout, TimeProvider.System, cancellationToken);
            await journal.Writer.Flush.Entered.WaitAsync(StallTimeout, TimeProvider.System, cancellationToken);
            _ = await Assert.That(journal.Journal.NextSequence).IsEqualTo(beforeFlush);
        }
        finally
        {
            journal.Writer.ReleaseAll();
        }

        _ = await Assert.That(applier.AppliedIndex).IsEqualTo(3UL);
        await SequenceAssert.EqualAsync(["k1", "k2", "k3"], memory.Applied.ToArray(), StringComparer.Ordinal);
    }

    /// <summary>A restarted owner catches memory up with the committed entries above the durable applied index while the node journal flush is stalled.</summary>
    /// <param name="groupCommit">Whether journal group commit is enabled.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task RestartCatchUpDoesNotWaitForFlush(bool groupCommit, CancellationToken cancellationToken)
    {
        await using (var registry = await OpenRegistryAsync(GroupDir(), cancellationToken))
        {
            await using var committer = CreateCommitter(registry, new ScriptedGateway());
            await WriteAsync(committer, ["k1", "k2", "k3"], cancellationToken);
        }

        await using var journal = await CreateWarmJournalAsync(groupCommit, cancellationToken);
        var memory = new StubCache();
        await using var restarted = await OpenRegistryAsync(GroupDir(), cancellationToken);
        await using var owner = CreateCommitter(restarted, new ScriptedGateway(), CreateJournaledCache(journal, memory), NullLogger<ReplicaGroupCommitter>.Instance);
        journal.Writer.Flush.Arm();
        var beforeFlush = journal.Journal.NextSequence;
        try
        {
            await owner.CommitSetAsync(NewOperationId(), "cache", "k4", Entry("k4"), cancellationToken).WaitAsync(StallTimeout, TimeProvider.System, cancellationToken);
            await journal.Writer.Flush.Entered.WaitAsync(StallTimeout, TimeProvider.System, cancellationToken);
            _ = await Assert.That(journal.Journal.NextSequence).IsEqualTo(beforeFlush);
            var checkpoint = owner.FlushAppliedAsync(journal.Journal, cancellationToken);
            _ = await Assert.That(checkpoint.IsCompleted).IsFalse();
            _ = await Assert.That(owner.Applier.AppliedIndex).IsEqualTo(4UL);
            _ = await Assert.That((await StatusAsync(restarted, cancellationToken)).LastAppliedIndex).IsEqualTo(0UL);
            journal.Writer.Flush.Release();
            await checkpoint.WaitAsync(StallTimeout, TimeProvider.System, cancellationToken);
            var persisted = await StatusAsync(restarted, cancellationToken);
            _ = await Assert.That(persisted.LastAppliedIndex).IsEqualTo(4UL);
            _ = await Assert.That(journal.Journal.NextSequence).IsEqualTo(beforeFlush + 4);
            _ = await Assert.That(restarted.TryGetLog("n1", out var log)).IsTrue();
            await owner.Applier.CatchUpAsync(log!, persisted.LastAppliedIndex, persisted.CommitIndex, cancellationToken);
            await journal.Journal.AwaitDurabilityCommitAsync(cancellationToken);
            _ = await Assert.That(journal.Journal.NextSequence).IsEqualTo(beforeFlush + 4);
        }
        finally
        {
            journal.Writer.ReleaseAll();
        }

        await SequenceAssert.EqualAsync(["k1", "k2", "k3", "k4"], memory.Applied.ToArray(), StringComparer.Ordinal);
    }

    /// <summary>The Raft apply proceeds while WAL sync stalls, but its durable index must wait.</summary>
    /// <param name="fail">Inject a disk failure.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task WalReplicaCheckpoint(bool fail, CancellationToken token)
    {
        await using var journal = await CreateWarmJournalAsync(true, token);
        var memory = new StubCache();
        var window = new WalApplyWindow(8, 0);
        var queue = new WalReadyQueue(1, 8, 65536, 65536, 8192, TimeProvider.System, window);
        var executor = new DurableMutationExecutor(journal.Journal, NullLogger<DurableMutationExecutor>.Instance)
        {
            Wal = new WalMutationRoute(queue, static _ => 0),
        };
        var local = new JournalLoggingCacheDecorator<StoredValue>(memory, executor, TimeProvider.System, memory);
        await using var registry = await OpenRegistryAsync(GroupDir(), token);
        await using var committer = CreateCommitter(registry, new ScriptedGateway(), local, NullLogger<ReplicaGroupCommitter>.Instance);
        var path = Path.Join(Dir, "replica.wal");
        using var file = new StallableJournalSegmentWriter();
        using var owner = new WalGroupWriter(queue, file, _ => path, new WalFlushWindow(8, 512));
        await using var thread = ThreadRace.Start((owner, queue), static s => s.owner.Run(), static s => s.queue.Close(), token);
        file.Flush.Arm();
        try
        {
            await WriteAsync(committer, ["k1", "k2", "k3"], token);
            await file.Flush.Entered.WaitAsync(StallTimeout, TimeProvider.System, token);
            var flush = committer.FlushAppliedAsync(queue, token);
            _ = await Assert.That(flush.IsCompleted).IsFalse();
            _ = await Assert.That((await StatusAsync(registry, token)).LastAppliedIndex).IsEqualTo(0UL);
            _ = await Assert.That(window.Through).IsEqualTo(0UL);
            if (fail)
            {
                file.Flush.ReleaseWithFailure(new IOException("replica sync failure"));
                _ = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException>(flush, StallTimeout, TimeProvider.System, token);
            }
            else
            {
                file.Flush.Release();
                await flush.WaitAsync(StallTimeout, TimeProvider.System, token);
            }
        }
        finally
        {
            file.ReleaseAll();
            queue.Close();
        }

        await thread.Completion.WaitAsync(StallTimeout, TimeProvider.System, token);
        _ = await Assert.That((await StatusAsync(registry, token)).LastAppliedIndex).IsEqualTo(fail ? 0UL : 3UL);
        _ = await Assert.That(window.Through).IsEqualTo(fail ? 0UL : 3UL);
        _ = await Assert.That(window.Available).IsEqualTo(8);
        await SequenceAssert.EqualAsync(["k1", "k2", "k3"], memory.Applied.ToArray(), StringComparer.Ordinal);
    }

    private static JournalLoggingCacheDecorator<StoredValue> CreateJournaledCache(StallableJournal journal, StubCache memory) => new(
        memory,
        WalTestJournal.Executor(journal.Journal),
        TimeProvider.System,
        memory);

    private static async Task ReapplyAsync(ReplicaGroupApplier applier, byte[][] payloads, CancellationToken cancellationToken)
    {
        var logIndex = 0UL;
        foreach (var payload in payloads)
        {
            logIndex++;
            await applier.ApplyAsync(logIndex, payload, cancellationToken);
        }
    }

    private static async Task WriteAsync(ReplicaGroupCommitter committer, string[] keys, CancellationToken cancellationToken)
    {
        foreach (var key in keys)
            await committer.CommitSetAsync(NewOperationId(), "cache", key, Entry(key), cancellationToken).WaitAsync(StallTimeout, TimeProvider.System, cancellationToken);
    }

    /// <summary>Creates a journal whose segment header and a first frame are already durable, so a later stall catches only the frames under test.</summary>
    /// <param name="groupCommit">Whether journal group commit is enabled.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    /// <returns>The started journal.</returns>
    private async Task<StallableJournal> CreateWarmJournalAsync(bool groupCommit, CancellationToken cancellationToken)
    {
        var journal = await StallableJournal.CreateAsync(Directory.CreateDirectory(Path.Join(Dir, "node")).FullName, groupCommit, cancellationToken);
        try
        {
            await journal.Journal.AppendPutAsync(CacheKey.Default("w"), JournalEntryPayloadKit.EncodePut("w"), cancellationToken);
            await journal.Journal.AwaitDurabilityCommitAsync(cancellationToken);
            return journal;
        }
        catch
        {
            await journal.DisposeAsync();
            throw;
        }
    }

    private string GroupDir() => Directory.CreateDirectory(Path.Join(Dir, "group")).FullName;

    private readonly record struct FlushState(bool FlushCompleted, ulong LastAppliedIndex);
}
