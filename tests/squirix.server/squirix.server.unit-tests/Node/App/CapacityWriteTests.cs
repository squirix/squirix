using System;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Cache;
using Squirix.Server.Acorin.Disk;
using Squirix.Server.Acorin.Index;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.Core;
using Squirix.Server.Errors;
using Squirix.Server.Logging;
using Squirix.Server.Node.App;
using Squirix.Server.Node.App.Decorators;
using Squirix.Server.Node.MemoryPressure;
using Squirix.Server.Storage.Journaling.Ready;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.App;

/// <summary>Compares capacity decisions in live Acorin, the durable log and fresh replay.</summary>
public sealed class CapacityWriteTests : IsolatedStorageTestBase
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(20);
    private static readonly CacheKey Victim = CacheKey.Default("victim");
    private static readonly CacheKey First = CacheKey.Default("first");
    private static readonly CacheKey Second = CacheKey.Default("second");

    /// <summary>Two independent puts that fit separately cannot both spend the same remaining memory.</summary>
    /// <param name="bounded">Use namespace capacity or the combining path.</param>
    /// <param name="add">Use a conditional insert for the competing write.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(true, false)]
    [Arguments(true, true)]
    [Arguments(false, false)]
    [Arguments(false, true)]
    public async Task PendingInsert(bool bounded, bool add, CancellationToken token)
    {
        await using var journal = await StallableJournal.CreateAsync(Dir, true, token);
        var memory = bounded ? EmptyOwner() : TestCache.CreateStoredValue(TimeProvider.System);
        var accounting = new MemoryUsageAccounting(memory);
        var cache = Writes(journal.Journal, memory, Admission(accounting, 2000));
        var other = new CacheKey("other", "second");
        var large = new NodeCacheEntry<StoredValue>(StoredValue.FromBinary(new byte[1200]), 1);
        journal.Writer.Flush.Arm();
        var pending = WriteAsync(cache, First, large, token);
        try
        {
            await journal.Writer.Flush.Entered.WaitAsync(Bound, TimeProvider.System, token);
            Task competing;
            if (add)
                competing = cache.TryAddEntryAsync(string.Empty, other, large, token).AsTask();
            else
                competing = WriteAsync(cache, other, large, token);
            _ = await NodeAsyncAssert.ThrowsAsync<ResourceExhaustedException>(competing, TimeSpan.FromSeconds(5), TimeProvider.System, token);
            _ = await Assert.That(journal.Journal.ReadyQueue.Outstanding).IsEqualTo(1);
            _ = await Assert.That(memory.EntryCount).IsEqualTo(0);
        }
        finally
        {
            journal.Writer.Flush.Release();
        }

        await pending.WaitAsync(Bound, TimeProvider.System, token);

        _ = await Assert.That(accounting.ReadRejectedWriteCount()).IsEqualTo(1L);
        _ = await Assert.That(journal.Journal.AppendedOps).IsEqualTo(1);
        _ = await Assert.That(memory.GetEntry(other, token)).IsNull();
        await WriteAsync(cache, First, large, token);
        await PutAsync(cache, First, 1, token);
        _ = await Assert.That(await cache.TryAddEntryAsync(string.Empty, other, large, token)).IsTrue();
        _ = await Assert.That(memory.EntryCount).IsEqualTo(2);
        _ = await Assert.That(journal.Journal.AppendedOps).IsEqualTo(4);
    }

    /// <summary>A definite refusal must release both domains and leave the selected victim available.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task AbortedEviction(CancellationToken token)
    {
        await using var journal = await StallableJournal.CreateAsync(Dir, true, token);
        var memory = EmptyOwner();
        var cache = Writes(journal.Journal, memory, Admission(new MemoryUsageAccounting(memory), 2000));
        await PutAsync(cache, Victim, 1, token);
        await PutAsync(cache, Second, 2, token);
        var rejected = new NodeCacheEntry<StoredValue>(StoredValue.FromBinary(new byte[3000]), 1);
        _ = await NodeAsyncAssert.ThrowsAsync<ResourceExhaustedException>(WriteAsync(cache, First, rejected, token), Bound, TimeProvider.System, token);
        _ = await Assert.That(journal.Journal.ReadyQueue.Outstanding).IsEqualTo(0);
        _ = await Assert.That(journal.Journal.AppendedOps).IsEqualTo(2);
        _ = await Assert.That((await cache.GetEntryAsync(Victim, token).AsTask().WaitAsync(Bound, TimeProvider.System, token))?.Value.Integer).IsEqualTo(1L);
        await PutAsync(cache, First, 3, token).WaitAsync(Bound, TimeProvider.System, token);
        _ = await Assert.That(memory.GetEntry(Victim, token)).IsNull();
        _ = await Assert.That(memory.GetEntry(First, token)?.Value.Integer).IsEqualTo(3L);
        _ = await Assert.That(memory.GetEntry(Second, token)?.Value.Integer).IsEqualTo(2L);
        _ = await Assert.That(journal.Journal.AppendedOps).IsEqualTo(3);
    }

    /// <summary>Competing inserts must use a free slot at most once and never evict the same key twice.</summary>
    /// <param name="full">Start full or with one remaining slot.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task CompetingInserts(bool full, CancellationToken token)
    {
        await using var journal = await StallableJournal.CreateAsync(Dir, true, token);
        var memory = EmptyOwner();
        var cache = Writes(journal.Journal, memory);
        var older = CacheKey.Default("older");
        if (full)
            await PutAsync(cache, older, 1, token);
        await PutAsync(cache, Victim, 2, token);
        journal.Writer.Flush.Arm();
        var first = PutAsync(cache, First, 3, token);
        Task second;
        try
        {
            await journal.Writer.Flush.Entered.WaitAsync(Bound, TimeProvider.System, token);
            journal.Writer.Write.Arm();
            second = PutAsync(cache, Second, 4, token);
            _ = await Assert.That(journal.Journal.ReadyQueue.Outstanding).IsEqualTo(1);
            _ = await Assert.That(second.IsCompleted).IsFalse();
            _ = await Assert.That(memory.EntryCount).IsEqualTo(full ? 2 : 1);
            _ = await Assert.That(memory.GetEntry(Victim, token)?.Value.Integer).IsEqualTo(2L);
            _ = await Assert.That(memory.GetEntry(First, token)).IsNull();
            _ = await Assert.That(memory.GetEntry(Second, token)).IsNull();

            journal.Writer.Flush.Release();
            await journal.Writer.Write.Entered.WaitAsync(Bound, TimeProvider.System, token);
            await first.WaitAsync(Bound, TimeProvider.System, token);
            _ = await Assert.That(memory.EntryCount).IsEqualTo(2);
            _ = await Assert.That(memory.GetEntry(older, token)).IsNull();
            _ = await Assert.That(memory.GetEntry(Victim, token)?.Value.Integer).IsEqualTo(2L);
            _ = await Assert.That(memory.GetEntry(First, token)?.Value.Integer).IsEqualTo(3L);
            _ = await Assert.That(memory.GetEntry(Second, token)).IsNull();
        }
        finally
        {
            journal.Writer.Flush.Release();
            journal.Writer.Write.Release();
        }

        await Task.WhenAll(first, second).WaitAsync(Bound, TimeProvider.System, token);
        await CheckPairAsync(memory, older, token);
        _ = await Assert.That(journal.Journal.ReadyQueue.Outstanding).IsEqualTo(0);
        await journal.ShutdownAsync();
        await CheckVictimsAsync(full, older, token);
        var recovered = await new JournalReplayKit(Dir).RecoverIntoAsync(EmptyOwner(), TimeProvider.System, token);
        await CheckPairAsync(recovered, older, token);
    }

    /// <summary>A stalled scratch append cannot prevent a different namespace from applying a durable write.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task ScratchQuotaDuringApply(CancellationToken token)
    {
        using var payloads = Storage(Dir);
        var store = payloads.BackingStore!;
        var adapter = Owner(payloads);
        ICacheOwner<StoredValue> memory = adapter;
        var segment = Route(store, First).Segment;
        var next = OnSegment(store, First.Namespace, segment);
        var other = Peer(store, adapter, First, "independent");
        await using var journal = await StallableJournal.CreateAsync(Dir, true, 0, 64, 8, token);
        var cache = Writes(journal.Journal, memory, Admission(new MemoryUsageAccounting(memory), 20 << 20));
        var bytes = new byte[16 << 20];
        bytes[0] = 73;
        bytes[^1] = 19;
        using var release = new ManualResetEventSlim();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        segment.BeforeHeadPublication = () =>
        {
            _ = entered.TrySetResult();
            if (!release.Wait(Bound, CancellationToken.None))
                throw new TimeoutException("Blocked scratch append was not released.");
            throw new ScratchCapacityException();
        };

        var entry = new NodeCacheEntry<StoredValue>(StoredValue.FromBinary(bytes), 1);
        var waiting = Task.CompletedTask;
        var stalled = cache.SetEntryAsync(string.Empty, First, entry, token).AsTask();
        try
        {
            await entered.Task.WaitAsync(Bound, TimeProvider.System, token);
            _ = await Assert.That(journal.Journal.NextSequence).IsEqualTo(2UL);
            waiting = WriteAsync(cache, next, new NodeCacheEntry<StoredValue>(StoredValue.FromBinary(bytes[..(1 << 20)]), 1), token);
            await CheckIndependentAsync(cache, other, entry, token);
            _ = await Assert.That(waiting.IsCompleted).IsFalse();
            _ = await Assert.That(journal.Journal.ReadyQueue.Outstanding).IsEqualTo(0);
            _ = await Assert.That(journal.Journal.NextSequence).IsEqualTo(3UL);
            _ = await Assert.That(stalled.IsCompleted).IsFalse();
            _ = await Assert.That(memory.GetEntry(other, token)?.Value.Integer).IsEqualTo(42L);
            _ = await Assert.That(journal.Journal.ReadyQueue.ApplyWindow!.Through).IsEqualTo(0UL);
        }
        finally
        {
            segment.BeforeHeadPublication = null;
            release.Set();
            await Task.WhenAll(stalled, waiting).WaitAsync(Bound, TimeProvider.System, token);
        }

        await CheckPressureLogAsync(journal, memory, (next, other), bytes, token);
    }

    internal static ICacheOwner<StoredValue> EmptyOwner() =>
        TestCache.CreateStoredValue(TimeProvider.System, capacity: 2, policy: EvictionPolicyType.Fifo);

    internal static PayloadStore Storage(string directory) =>
        PayloadStore.Create(new DiagnosticSinkAdapter(NullLogger<PayloadStore>.Instance), allowResidentFallback: true, scratchRoot: directory);

    internal static AcorinCacheAdapter<StoredValue> Owner(PayloadStore payloads, ReplacementPolicy policy = ReplacementPolicy.Fifo) =>
        new(new NodeCache<SlotValue>(TimeProvider.System, new EntrySizeEstimator<SlotValue>(), (payloads, true), new AdmissionBounds { Capacity = 2, Policy = policy }), TimeProvider.System, payloads);

    internal static JournalLoggingCacheDecorator<StoredValue> Writes(WalCoordinator journal, ICacheOwner<StoredValue> memory, ReplacementAdmission<StoredValue>? admission = null) =>
        TrackWrites(journal, memory, admission).Cache;

    internal static (JournalLoggingCacheDecorator<StoredValue> Cache, DurableMutationExecutor Executor) TrackWrites(
        WalCoordinator journal,
        ICacheOwner<StoredValue> memory,
        ReplacementAdmission<StoredValue>? admission = null)
    {
        var executor = new DurableMutationExecutor(journal, NullLogger<DurableMutationExecutor>.Instance, memory.HasCapacity)
        {
            Wal = new WalMutationRoute(journal.ReadyQueue, static _ => 0),
        };
        var cache = new JournalLoggingCacheDecorator<StoredValue>(
            new RequestCacheAdapter<StoredValue>(memory), executor, journal.ReadyQueue.Clock, memory.RawReader, capacityCache: memory.HasCapacity ? memory : null)
        {
            CombineLocalWrites = true,
            ReplacementAdmission = admission,
        };
        return (cache, executor);
    }

    internal static Task PutAsync(JournalLoggingCacheDecorator<StoredValue> cache, CacheKey key, int value, CancellationToken token) =>
        cache.SetEntryAsync(string.Empty, key, new NodeCacheEntry<StoredValue>(StoredValue.FromInteger(value), 1), token).AsTask();

    internal static CacheKey Peer(MemoryStore store, AcorinCacheAdapter<StoredValue> memory, CacheKey key, string scope)
    {
        var source = Route(store, key);
        var same = string.Equals(scope, key.Namespace, StringComparison.Ordinal);
        for (var i = 0; i < 4096; i++)
        {
            var suffix = i.ToString(CultureInfo.InvariantCulture);
            var candidate = new CacheKey(same ? scope : scope + suffix, suffix);
            if (!same && memory.MutationGroupIndex(candidate) == memory.MutationGroupIndex(key))
                continue;
            var route = Route(store, candidate);
            if (route.Group != source.Group && route.Segment != source.Segment)
                return candidate;
        }

        throw new InvalidOperationException("No independent backing route.");
    }

    internal static (int Group, DiskStore Segment) Route(MemoryStore store, CacheKey key)
    {
        var lookup = new CacheLookupKey(key.Namespace, key.Key);
        using var encoded = new KeyedSlotIndex<StoredValue>.EncodedKey(in lookup, stackalloc byte[256]);
        var hash = MemoryStore.OwnedRecords.Hash(store, encoded.Bytes);
        return (MemoryStore.OwnedRecords.GroupFor(store, hash), MemoryStore.ScratchMaintenance.Segment(store, hash));
    }

    private static ReplacementAdmission<StoredValue> Admission(MemoryUsageAccounting accounting, long limit)
    {
        var pressure = new StateEvaluator(new PressureOptions { MaxEstimatedCacheBytes = limit, CriticalPressureThresholdPercent = 100 });
        return new ReplacementAdmission<StoredValue>(new PressureGate(pressure, accounting, "node", null), new AdmissionSizeEstimator<StoredValue>());
    }

    private static async Task CheckIndependentAsync(
        JournalLoggingCacheDecorator<StoredValue> cache,
        CacheKey other,
        NodeCacheEntry<StoredValue> large,
        CancellationToken token)
    {
        // The first 16 MiB has synced but has no live footprint yet. Only the smaller write fits.
        _ = await NodeAsyncAssert.ThrowsAsync<ResourceExhaustedException>(
            WriteAsync(cache, other, large, token), TimeSpan.FromSeconds(5), TimeProvider.System, token);
        await PutAsync(cache, other, 42, token).WaitAsync(Bound, TimeProvider.System, token);
    }

    private static Task WriteAsync(JournalLoggingCacheDecorator<StoredValue> cache, CacheKey key, NodeCacheEntry<StoredValue> entry, CancellationToken token) =>
        cache.SetEntryAsync(string.Empty, key, entry, token).AsTask();

    private static CacheKey OnSegment(MemoryStore store, string scope, DiskStore segment)
    {
        for (var i = 0; i < 4096; i++)
        {
            var candidate = new CacheKey(scope, i.ToString(CultureInfo.InvariantCulture));
            if (Route(store, candidate).Segment == segment)
                return candidate;
        }

        throw new InvalidOperationException("No peer on the stalled backing segment.");
    }

    private static async Task CheckPressureAsync(ICacheOwner<StoredValue> cache, CacheKey next, CacheKey other, byte[] bytes, CancellationToken token)
    {
        _ = await Assert.That(cache.EntryCount).IsEqualTo(3);
        _ = await Assert.That(cache.GetEntry(First, token)!.Value.Memory.Span.SequenceEqual(bytes)).IsTrue();
        _ = await Assert.That(cache.GetEntry(next, token)!.Value.Memory.Span.SequenceEqual(bytes.AsSpan(0, 1 << 20))).IsTrue();
        _ = await Assert.That(cache.GetEntry(other, token)?.Value.Integer).IsEqualTo(42L);
    }

    private static async Task CheckPairAsync(ICacheOwner<StoredValue> cache, CacheKey older, CancellationToken token)
    {
        _ = await Assert.That(cache.EntryCount).IsEqualTo(2);
        _ = await Assert.That(cache.GetEntry(older, token)).IsNull();
        _ = await Assert.That(cache.GetEntry(Victim, token)).IsNull();
        _ = await Assert.That(cache.GetEntry(First, token)?.Value.Integer).IsEqualTo(3L);
        _ = await Assert.That(cache.GetEntry(Second, token)?.Value.Integer).IsEqualTo(4L);
    }

    private async Task CheckPressureLogAsync(StallableJournal journal, ICacheOwner<StoredValue> memory, (CacheKey Next, CacheKey Other) keys, byte[] bytes, CancellationToken token)
    {
        var (next, other) = keys;
        _ = await Assert.That(journal.Journal.ReadyQueue.ApplyWindow!.Through).IsEqualTo(3UL);
        _ = await Assert.That(journal.Journal.ReadyQueue.Outstanding).IsEqualTo(0);
        await CheckPressureAsync(memory, next, other, bytes, token);
        await journal.ShutdownAsync();
        var kit = new JournalReplayKit(Dir, journalMaxSegmentMb: 64);
        var recovered = await kit.RecoverIntoAsync(EmptyOwner(), TimeProvider.System, token);
        await CheckPressureAsync(recovered, next, other, bytes, token);
        using var records = WalTestJournal.Replay(Dir, token).GetEnumerator();
        foreach (var key in new[] { First, other, next })
        {
            _ = await Assert.That(records.MoveNext()).IsTrue();
            _ = await Assert.That(records.Current.Key).IsEqualTo(key);
            _ = await Assert.That(records.Current.EvictedKey).IsNull();
        }

        _ = await Assert.That(records.MoveNext()).IsFalse();
    }

    private async Task CheckVictimsAsync(bool full, CacheKey older, CancellationToken token)
    {
        using var records = WalTestJournal.Replay(Dir, token).GetEnumerator();
        if (full)
        {
            _ = await Assert.That(records.MoveNext()).IsTrue();
            _ = await Assert.That(records.Current.Key).IsEqualTo(older);
            _ = await Assert.That(records.Current.EvictedKey).IsNull();
        }

        _ = await Assert.That(records.MoveNext()).IsTrue();
        _ = await Assert.That(records.Current.Key).IsEqualTo(Victim);
        _ = await Assert.That(records.Current.EvictedKey).IsNull();
        _ = await Assert.That(records.MoveNext()).IsTrue();
        _ = await Assert.That(records.Current.Key).IsEqualTo(First);
        _ = await Assert.That(records.Current.EvictedKey).IsEqualTo(full ? older.Key : null);
        _ = await Assert.That(records.MoveNext()).IsTrue();
        _ = await Assert.That(records.Current.Key).IsEqualTo(Second);
        _ = await Assert.That(records.Current.EvictedKey).IsEqualTo(Victim.Key);
        _ = await Assert.That(records.MoveNext()).IsFalse();
    }
}
