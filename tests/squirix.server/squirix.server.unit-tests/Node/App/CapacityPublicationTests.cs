using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Core;
using Squirix.Server.Errors;
using Squirix.Server.Node.App;
using Squirix.Server.Node.App.Decorators;
using Squirix.Server.Storage.Journaling.Ready;
using Squirix.Server.TestKit;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.App;

/// <summary>Compares capacity decisions in live Acorin, the durable log and fresh replay.</summary>
public sealed class CapacityPublicationTests : IsolatedStorageTestBase
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(20);
    private static readonly CacheKey Victim = CacheKey.Default("victim");
    private static readonly CacheKey First = CacheKey.Default("first");
    private static readonly CacheKey Second = CacheKey.Default("second");

    /// <summary>Free slots can be reserved independently before either insert is visible.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task ParallelSlots(CancellationToken token)
    {
        await using var journal = await StallableJournal.CreateAsync(Dir, true, token);
        var memory = CapacityWriteTests.EmptyOwner();
        var cache = CapacityWriteTests.Writes(journal.Journal, memory);
        journal.Writer.Flush.Arm();
        var first = CapacityWriteTests.PutAsync(cache, First, 1, token);
        Task second;
        try
        {
            await journal.Writer.Flush.Entered.WaitAsync(Bound, TimeProvider.System, token);
            second = CapacityWriteTests.PutAsync(cache, Second, 2, token);
            _ = await Assert.That(journal.Journal.ReadyQueue.Outstanding).IsEqualTo(2);
            _ = await Assert.That(memory.EntryCount).IsEqualTo(0);
        }
        finally
        {
            journal.Writer.Flush.Release();
        }

        await Task.WhenAll(first, second).WaitAsync(Bound, TimeProvider.System, token);
        _ = await Assert.That(memory.EntryCount).IsEqualTo(2);
        _ = await Assert.That(memory.GetEntry(First, token)?.Value.Integer).IsEqualTo(1L);
        _ = await Assert.That(memory.GetEntry(Second, token)?.Value.Integer).IsEqualTo(2L);
    }

    /// <summary>Only the two publication keys wait for the outcome of an eviction.</summary>
    /// <param name="backed">Use distinct backing groups and segments.</param>
    /// <param name="fail">Stop the WAL during sync.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(false, true)]
    [Arguments(false, false)]
    [Arguments(true, true)]
    [Arguments(true, false)]
    public async Task PairVisibility(bool backed, bool fail, CancellationToken token)
    {
        using var payloads = backed ? CapacityWriteTests.Storage(Dir) : null;
        var adapter = payloads == null ? null : CapacityWriteTests.Owner(payloads);
        ICacheOwner<StoredValue> memory = adapter ?? CapacityWriteTests.EmptyOwner();
        var target = adapter == null ? First : CapacityWriteTests.Peer(payloads!.BackingStore!, adapter, Victim, Victim.Namespace);
        await using var journal = await StallableJournal.CreateAsync(Dir, true, token);
        var (cache, executor) = CapacityWriteTests.TrackWrites(journal.Journal, memory);
        var available = journal.Journal.ReadyQueue.ApplyWindow!.Available;
        await CapacityWriteTests.PutAsync(cache, Victim, 1, token);
        await CapacityWriteTests.PutAsync(cache, Second, 2, token);
        journal.Writer.Flush.Arm();
        var put = CapacityWriteTests.PutAsync(cache, target, 3, token);
        Task<NodeCacheEntry<StoredValue>?> incoming;
        Task<NodeCacheValueResult<StoredValue>> outgoing;
        var update = Task.CompletedTask;
        try
        {
            await journal.Writer.Flush.Entered.WaitAsync(Bound, TimeProvider.System, token);
            incoming = ReadIncomingAsync(cache, target, token);
            outgoing = ReadOutgoingAsync(cache, token);
            _ = await Assert.That(incoming.IsCompleted).IsFalse();
            _ = await Assert.That(outgoing.IsCompleted).IsFalse();
            _ = await Assert.That((await cache.GetEntryAsync(Second, token))?.Value.Integer).IsEqualTo(2L);
            if (fail)
            {
                journal.Journal.FailJournalPipeline(new InvalidOperationException("Injected failure during eviction sync."));
                _ = await Assert.That(journal.Journal.ReadyQueue.Outstanding).IsEqualTo(1);
            }
            else
            {
                update = CapacityWriteTests.PutAsync(cache, Second, 4, token);
                _ = await Assert.That(journal.Journal.ReadyQueue.Outstanding).IsEqualTo(2);
            }
        }
        finally
        {
            journal.Writer.Flush.Release();
        }

        if (fail)
        {
            await CheckQuarantineAsync(cache, put, incoming, outgoing, token);

            // Failure wakes callers before the writer can safely release its in-flight buffer.
            await journal.Journal.WaitForWriterAsync(Bound, token);
            await CheckReleasedAsync(journal.Journal.ReadyQueue, executor, available);
            return;
        }

        await Task.WhenAll(put, update).WaitAsync(Bound, TimeProvider.System, token);
        _ = await Assert.That((await incoming)?.Value.Integer).IsEqualTo(3L);
        _ = await Assert.That((await outgoing).Found).IsFalse();
        _ = await Assert.That(memory.GetEntry(Second, token)?.Value.Integer).IsEqualTo(4L);
        await CheckReleasedAsync(journal.Journal.ReadyQueue, executor, available);
    }

    /// <summary>LFU can choose the incoming key itself. Recovery must leave the resident untouched.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task SelfVictim(CancellationToken token)
    {
        await using var journal = await StallableJournal.CreateAsync(Dir, true, token);
        var memory = CreateLfu();
        var cache = CapacityWriteTests.Writes(journal.Journal, memory);
        await CapacityWriteTests.PutAsync(cache, Victim, 1, token);
        _ = await Assert.That((await cache.GetValueAsync(Victim, token)).Found).IsTrue();
        var entry = new NodeCacheEntry<StoredValue>(StoredValue.FromInteger(2), 1);
        _ = await Assert.That(await cache.TryAddEntryAsync(string.Empty, First, entry, token)).IsTrue();
        _ = await Assert.That(memory.GetEntry(First, token)).IsNull();
        _ = await Assert.That(memory.GetEntry(Victim, token)?.Value.Integer).IsEqualTo(1L);
        await journal.ShutdownAsync();
        using var records = WalTestJournal.Replay(Dir, token).GetEnumerator();
        _ = await Assert.That(records.MoveNext()).IsTrue();
        _ = await Assert.That(records.MoveNext()).IsTrue();
        _ = await Assert.That(records.Current.Key).IsEqualTo(First);
        _ = await Assert.That(records.Current.EvictedKey).IsEqualTo(First.Key);
        _ = await Assert.That(records.MoveNext()).IsFalse();
        var recovered = await new JournalReplayKit(Dir).RecoverIntoAsync(CreateLfu(), TimeProvider.System, token);
        _ = await Assert.That(recovered.EntryCount).IsEqualTo(1);
        _ = await Assert.That(recovered.GetEntry(First, token)).IsNull();
        _ = await Assert.That(recovered.GetEntry(Victim, token)?.Value.Integer).IsEqualTo(1L);

        static ICacheOwner<StoredValue> CreateLfu()
        {
            return TestCache.CreateStoredValue(TimeProvider.System, capacity: 1, policy: EvictionPolicyType.Lfu);
        }
    }

    /// <summary>Cancellation while waiting for a slot or the victim domain must not consume a sequence or strand a lease.</summary>
    /// <param name="full">Wait for the victim domain instead of a pending free slot.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task CancelBeforeTake(bool full, CancellationToken token)
    {
        await using var journal = await StallableJournal.CreateAsync(Dir, true, token);
        var memory = CapacityWriteTests.EmptyOwner();
        var (cache, executor) = CapacityWriteTests.TrackWrites(journal.Journal, memory);
        var queue = journal.Journal.ReadyQueue;
        var available = queue.ApplyWindow!.Available;
        await CapacityWriteTests.PutAsync(cache, Victim, 1, token);
        if (full)
            await CapacityWriteTests.PutAsync(cache, Second, 2, token);

        var waitingKey = full ? Victim : Second;
        using var cancel = CancellationTokenSource.CreateLinkedTokenSource(token);
        journal.Writer.Flush.Arm();
        var first = CapacityWriteTests.PutAsync(cache, First, 3, token);
        try
        {
            await journal.Writer.Flush.Entered.WaitAsync(Bound, TimeProvider.System, token);
            var bytes = queue.MemoryBytes;
            var disk = queue.DiskBytes;
            var waiting = CapacityWriteTests.PutAsync(cache, waitingKey, 4, cancel.Token);
            _ = await Assert.That(waiting.IsCompleted).IsFalse();
            await cancel.CancelAsync();
            _ = await NodeAsyncAssert.ThrowsAnyAsync<OperationCanceledException>(waiting, Bound, TimeProvider.System, token);
            _ = await Assert.That(executor.HeldKeyCount).IsEqualTo(1);
            _ = await Assert.That(queue.Outstanding).IsEqualTo(1);
            _ = await Assert.That(queue.MemoryBytes).IsEqualTo(bytes);
            _ = await Assert.That(queue.DiskBytes).IsEqualTo(disk);
        }
        finally
        {
            journal.Writer.Flush.Release();
        }

        await first.WaitAsync(Bound, TimeProvider.System, token);
        await CheckReleasedAsync(queue, executor, available);
        await CapacityWriteTests.PutAsync(cache, waitingKey, 5, token).WaitAsync(Bound, TimeProvider.System, token);
        await CheckReleasedAsync(queue, executor, available);
        _ = await Assert.That(journal.Journal.NextSequence).IsEqualTo(full ? 5UL : 4UL);
        _ = await Assert.That(memory.EntryCount).IsEqualTo(2);
        _ = await Assert.That(memory.GetEntry(First, token)?.Value.Integer).IsEqualTo(3L);
        _ = await Assert.That(memory.GetEntry(waitingKey, token)?.Value.Integer).IsEqualTo(5L);
    }

    private static async Task CheckReleasedAsync(WalReadyQueue queue, DurableMutationExecutor executor, int available)
    {
        _ = await Assert.That(executor.HeldKeyCount).IsEqualTo(0);
        _ = await Assert.That(queue.Outstanding).IsEqualTo(0);
        _ = await Assert.That(queue.MemoryBytes).IsEqualTo(0L);
        _ = await Assert.That(queue.ApplyWindow!.Available).IsEqualTo(available);
    }

    private static async Task CheckQuarantineAsync(
        JournalLoggingCacheDecorator<StoredValue> cache,
        Task put,
        Task incoming,
        Task outgoing,
        CancellationToken token)
    {
        var error = await NodeAsyncAssert.ThrowsAsync<SquirixException>(put, Bound, TimeProvider.System, token);
        _ = await Assert.That(error.Code).IsEqualTo(SquirixErrorCode.CommitOutcomeUnknown);
        _ = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException>(incoming, Bound, TimeProvider.System, token);
        _ = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException>(outgoing, Bound, TimeProvider.System, token);
        _ = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException>(cache.GetValueWithDeadlineAsync(Victim, token).AsTask(), Bound, TimeProvider.System, token);
        _ = await Assert.That((await cache.GetEntryAsync(Second, token))?.Value.Integer).IsEqualTo(2L);
    }

    private static Task<NodeCacheEntry<StoredValue>?> ReadIncomingAsync(JournalLoggingCacheDecorator<StoredValue> cache, CacheKey target, CancellationToken token) =>
        cache.GetEntryAsync(target, token).AsTask();

    private static Task<NodeCacheValueResult<StoredValue>> ReadOutgoingAsync(JournalLoggingCacheDecorator<StoredValue> cache, CancellationToken token) =>
        cache.GetValueAsync(Victim, token).AsTask();
}
