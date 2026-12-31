using System;
using System.Collections.Frozen;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Cache;
using Squirix.Server.Acorin.Index;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.Core;
using Squirix.Server.Logging;
using Squirix.Server.Node.App;
using Squirix.Server.Node.App.Decorators;
using Squirix.Server.Storage.Journaling;
using Squirix.Server.Storage.Journaling.Ready;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.UnitTests.Support;
using Squirix.Testing;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using PayloadStore = Squirix.Server.Acorin.Disk.PayloadStore;

namespace Squirix.Server.UnitTests.Node.App;

/// <summary>Checks scheduler routes and the publication of decided mutations.</summary>
public sealed class AcorinMutationTests
{
    private static readonly DateTimeOffset Start = new(2030, 1, 1, 0, 0, 0, TimeSpan.Zero);
    private static readonly SlotKey Key = new("кэш-東京", new string('é', 1024));

    /// <summary>A stalled producer on one physical group cannot prevent sync and apply on a different group.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task IndependentWalGroups(CancellationToken token)
    {
        using var dir = new TempDirectory("wal-groups");
        using var store = PayloadStore.Create(new DiagnosticSinkAdapter(NullLogger<PayloadStore>.Instance), scratchRoot: dir);
        var cache = new NodeCache<SlotValue>(TimeProvider.System, null, (store, true));
        var adapter = new AcorinCacheAdapter<StoredValue>(cache, TimeProvider.System, store);
        var key = new CacheKey(Key.Namespace, Key.Key);
        var group = adapter.MutationGroupIndex(key);
        var peer = FindPeer(cache, (group + 1) % adapter.MutationGroupCount, "independent");
        var other = new CacheKey(peer.Namespace, peer.Key);
        var window = new WalApplyWindow(8, 0);
        var queue = new WalReadyQueue(adapter.MutationGroupCount, 2, 65536, 65536, 16384, TimeProvider.System, window);
        await using var journal = await StallableJournal.CreateAsync(dir, true, token);
        var executor = new DurableMutationExecutor(journal.Journal, NullLogger<DurableMutationExecutor>.Instance)
        {
            Wal = new WalMutationRoute(queue, adapter.MutationGroupIndex),
        };
        var cacheLayer = new JournalLoggingCacheDecorator<StoredValue>(
            new RequestCacheAdapter<StoredValue>(adapter), executor, TimeProvider.System, adapter);
        var path = Path.Join(dir, "isolated.wal");
        using var device = JournalSegmentWriterFactory.Create();
        using var owner = new WalGroupWriter(queue, device, _ => path, new WalFlushWindow(8, 512));
        await using var writer = ThreadRace.Start((owner, queue), static s => s.owner.Run(), static s => s.queue.Close(), token);
        var stalled = await queue.TakeAsync(group, 64, token);
        var entry = new NodeCacheEntry<StoredValue>(StoredValue.FromInteger(7), 1);
        var pending = StartWriteAsync(cacheLayer, key, entry, token);
        try
        {
            await cacheLayer.SetEntryAsync(string.Empty, other, entry, token).AsTask().WaitAsync(TimeSpan.FromSeconds(10), TimeProvider.System, token);
            _ = await Assert.That(pending.IsCompleted).IsFalse();
            _ = await Assert.That(window.Through).IsEqualTo(1UL);
            _ = await Assert.That(cache.GetEntry(peer, token)?.Value.Integer).IsEqualTo(7L);
            _ = await Assert.That(cache.GetEntry(Key, token)).IsNull();
        }
        finally
        {
            stalled.Abort();
        }

        await pending.WaitAsync(TimeSpan.FromSeconds(10), TimeProvider.System, token);
        queue.Close();
        await writer.Completion.WaitAsync(TimeSpan.FromSeconds(10), TimeProvider.System, token);
        _ = await Assert.That(window.Through).IsEqualTo(2UL);
        _ = await Assert.That(cache.GetEntry(Key, token)?.Value.Integer).IsEqualTo(7L);
        _ = await Assert.That(executor.HeldKeyCount).IsEqualTo(0);
    }

    /// <summary>The scheduler and storage must agree after a rented encoding buffer has been returned.</summary>
    /// <param name="backed">Open real segmented scratch storage.</param>
    /// <param name="capacity">Serialize the namespace for eviction.</param>
    /// <param name="cancellationToken">Test cancellation.</param>
    [Test]
    [Arguments(false, false)]
    [Arguments(false, true)]
    [Arguments(true, false)]
    [Arguments(true, true)]
    public async Task SchedulerUsesStorageGroup(bool backed, bool capacity, CancellationToken cancellationToken)
    {
        using var folder = new TempDirectory("acorin");
        using var store = PayloadStore.Create(
            new DiagnosticSinkAdapter(NullLogger<PayloadStore>.Instance),
            allowResidentFallback: !backed,
            scratchRoot: backed ? folder : Path.Join(folder, "missing"));
        var bounds = capacity ? new AdmissionBounds { Capacity = 2 } : null;
        var cache = new NodeCache<SlotValue>(new FakeTimeProvider(Start), null, (store, true), bounds);
        var adapter = new AcorinCacheAdapter<StoredValue>(cache, TimeProvider.System, store);
        var expected = capacity ? cache.PolicyGroupIndex(Key.Namespace) : PhysicalGroup(cache, store);
        var key = new CacheKey(Key.Namespace, Key.Key);
        _ = await Assert.That(store.BackingStore != null).IsEqualTo(backed);
        _ = await Assert.That(adapter.MutationGroupIndex(key)).IsEqualTo(expected);
        var before = cache.Inventory.StorageRevision(expected);
        var wrong = (expected + 1) % adapter.MutationGroupCount;
        _ = NodeExceptionAssert.For<ArgumentException>().Throws(
            (cache, wrong),
            static state => state.cache.ApplyDecided(state.wrong, [new DecidedMutation<SlotValue>(Key, Entry(99))]));
        _ = await Assert.That(cache.EntryCount).IsEqualTo(0);
        MutationScheduler<int, int>.IExecution? taken = null;
        var scheduler = new MutationScheduler<int, int>(
            adapter.MutationGroupCount,
            2,
            128,
            adapter.MutationGroupIndex,
            work => taken = work,
            TimeProvider.System,
            capacity);
        var ticket = await scheduler.SubmitAsync(key, adapter.MutationGroupIndex(key), 64, cancellationToken);
        var work = await Assert.That(taken).IsNotNull();
        _ = await Assert.That(scheduler.Inspect(expected).Calls).IsEqualTo(1);
        cache.ApplyDecided(work.Command, [new DecidedMutation<SlotValue>(Key, Entry(7))]);
        _ = await Assert.That(work.TryComplete(work.Command)).IsTrue();
        _ = await Assert.That(await ticket.Completion.WaitAsync(cancellationToken)).IsEqualTo(expected);
        await scheduler.StopAsync().WaitAsync(cancellationToken);
        _ = await Assert.That(cache.Inventory.StorageRevision(expected)).IsGreaterThan(before);
        _ = await Assert.That(cache.GetEntry(Key, cancellationToken)?.Value.Integer).IsEqualTo(7L);
    }

    /// <summary>Replacement, removal of an expired key and insertion match their scalar equivalents.</summary>
    /// <param name="backed">Use a keyed backing index.</param>
    /// <param name="cancellationToken">Test cancellation.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ScalarAndBatchAgree(bool backed, CancellationToken cancellationToken)
    {
        var clock = new FakeTimeProvider(Start);
        using var left = backed ? PayloadStore.Create(new DiagnosticSinkAdapter(NullLogger<PayloadStore>.Instance)) : null;
        using var right = backed ? PayloadStore.Create(new DiagnosticSinkAdapter(NullLogger<PayloadStore>.Instance)) : null;
        var scalar = new NodeCache<SlotValue>(clock, new EntrySizeEstimator<SlotValue>(), (left, true));
        var batch = new NodeCache<SlotValue>(clock, new EntrySizeEstimator<SlotValue>(), (right, true));
        var route = batch.MutationGroupIndex(Key);
        var remove = FindPeer(batch, route, "remove");
        var insert = FindPeer(batch, route, "insert");
        var old = Entry(1) with { ExpiresUtc = Start.UtcDateTime.AddTicks(1) };
        foreach (var target in new[] { scalar, batch })
        {
            target.Set(Key, old, cancellationToken);
            target.Set(remove, old, cancellationToken);
        }

        clock.Advance(TimeSpan.FromTicks(1));
        var replacement = Entry(2);
        scalar.Set(Key, replacement, cancellationToken);
        _ = scalar.Remove(remove, cancellationToken);
        scalar.Set(insert, Entry(3), cancellationToken);
        batch.ApplyDecided(route, [new DecidedMutation<SlotValue>(Key, replacement), new DecidedMutation<SlotValue>(remove, null), new DecidedMutation<SlotValue>(insert, Entry(3))]);
        _ = await Assert.That(batch.EntryCount).IsEqualTo(2);
        _ = await Assert.That(batch.EstimatedBytes).IsEqualTo(scalar.EstimatedBytes);
        _ = await Assert.That(batch.EstimatedBytes).IsGreaterThan(0L);
        _ = await Assert.That(batch.GetEntryRaw(remove, cancellationToken)).IsNull();
        _ = await Assert.That(batch.GetEntry(Key, cancellationToken)?.ToEntryWrite()).IsEqualTo(replacement);
        _ = await Assert.That(batch.GetEntry(insert, cancellationToken)?.Value.Integer).IsEqualTo(3L);
        var inventory = await InventoryAsync(batch, cancellationToken);
        _ = await Assert.That(inventory.SetEquals([Key, insert])).IsTrue();
        _ = await Assert.That(inventory.SetEquals(await InventoryAsync(scalar, cancellationToken))).IsTrue();
        clock.Advance(TimeSpan.FromTicks(20));
        _ = await Assert.That(batch.RemoveExpired()).IsEqualTo(2);
        _ = await Assert.That(batch.EstimatedBytes).IsEqualTo(0L);
    }

    /// <summary>A reader can expire the previous entry while an estimator prepares a replacement outside the gate.</summary>
    /// <param name="cancellationToken">Test cancellation.</param>
    [Test]
    public async Task ReaderExpiresOldVersionDuringApply(CancellationToken cancellationToken)
    {
        var clock = new FakeTimeProvider(Start);
        var estimator = new PausedEstimator();
        var cache = new NodeCache<SlotValue>(clock, estimator);
        var previous = Entry(1) with { ExpiresUtc = Start.UtcDateTime.AddTicks(1) };
        var replacement = Entry(2);
        cache.Set(Key, previous, cancellationToken);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var resume = new ManualResetEventSlim();
        var timeout = TimeSpan.FromSeconds(5);
        estimator.OnMeasure = () =>
        {
            _ = entered.TrySetResult();
            if (!resume.Wait(timeout, cancellationToken))
                throw new TimeoutException("Replacement preparation did not resume.");
        };

        var writer = Task.Factory.StartNew(
            () => cache.ApplyDecided(0, [new DecidedMutation<SlotValue>(Key, replacement), new DecidedMutation<SlotValue>(SlotKey.Default("b"), Entry(3))]),
            CancellationToken.None,
            TaskCreationOptions.LongRunning,
            TaskScheduler.Default);
        try
        {
            await entered.Task.WaitAsync(timeout, TimeProvider.System, cancellationToken);
            _ = await Assert.That(cache.GetEntry(Key, cancellationToken)?.ToEntryWrite()).IsEqualTo(previous);
            clock.Advance(TimeSpan.FromTicks(1));
            _ = await Assert.That(cache.GetEntry(Key, cancellationToken)).IsNull();
            _ = await Assert.That(writer.IsCompleted).IsFalse();
        }
        finally
        {
            resume.Set();
            await writer.WaitAsync(timeout, TimeProvider.System, CancellationToken.None);
        }

        _ = await Assert.That(cache.GetEntry(Key, cancellationToken)?.ToEntryWrite()).IsEqualTo(replacement);
        _ = await Assert.That(cache.EstimatedBytes).IsEqualTo(5L);
    }

    /// <summary>Malformed or wrongly routed batches cannot publish a valid prefix.</summary>
    /// <param name="cancellationToken">Test cancellation.</param>
    [Test]
    public async Task ValidateBeforePublishing(CancellationToken cancellationToken)
    {
        var cache = new NodeCache<SlotValue>(TimeProvider.System, null);
        _ = NodeExceptionAssert.For<ArgumentOutOfRangeException>().Throws(cache, static c => c.ApplyDecided(0, new DecidedMutation<SlotValue>[33]));
        _ = NodeExceptionAssert.For<ArgumentOutOfRangeException>().Throws(cache, static c => c.ApplyDecided(1, [new DecidedMutation<SlotValue>(Key, Entry(1))]));
        var relative = Entry(2) with { Expiration = TimeSpan.FromSeconds(1) };
        _ = NodeExceptionAssert.For<ArgumentException>().Throws(
            (cache, relative),
            static state => state.cache.ApplyDecided(0, [new DecidedMutation<SlotValue>(Key, Entry(1)), new DecidedMutation<SlotValue>(SlotKey.Default("b"), state.relative)]));
        _ = await Assert.That(cache.EntryCount).IsEqualTo(0);
        _ = await Assert.That(cache.GetEntryRaw(Key, cancellationToken)).IsNull();
    }

    /// <summary>Capacity publication uses the recorded victim even when a different key was touched most recently.</summary>
    /// <param name="cancellationToken">Test cancellation.</param>
    [Test]
    public async Task RecordedVictimIsPreserved(CancellationToken cancellationToken)
    {
        var cache = new NodeCache<SlotValue>(new FakeTimeProvider(Start), new EntrySizeEstimator<SlotValue>(), new AdmissionBounds { Capacity = 2 });
        var second = new SlotKey(Key.Namespace, "second");
        var third = new SlotKey(Key.Namespace, "third");
        cache.Set(Key, Entry(1), cancellationToken);
        cache.Set(second, Entry(2), cancellationToken);
        cache.ApplyDecided(0, [new DecidedMutation<SlotValue>(third, Entry(3), Victim: second)]);
        _ = await Assert.That(cache.EntryCount).IsEqualTo(2);
        _ = await Assert.That(cache.GetEntry(Key, cancellationToken)?.Version).IsEqualTo(1L);
        _ = await Assert.That(cache.GetEntryRaw(second, cancellationToken)).IsNull();
        _ = await Assert.That(cache.GetEntry(third, cancellationToken)?.Version).IsEqualTo(3L);
    }

    private static Task StartWriteAsync(JournalLoggingCacheDecorator<StoredValue> cache, CacheKey key, NodeCacheEntry<StoredValue> entry, CancellationToken token) =>
        cache.SetEntryAsync(string.Empty, key, entry, token).AsTask();

    private static EntryWrite<SlotValue> Entry(int id)
    {
        var origin = new EntryOrigin(new Guid(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11), ulong.CreateChecked(id));
        var tags = new Dictionary<string, string>(StringComparer.Ordinal) { ["id"] = id.ToString(CultureInfo.InvariantCulture) };
        return new EntryWrite<SlotValue>(SlotValue.FromInteger(id), id, Start.UtcDateTime.AddTicks(20), null, tags.ToFrozenDictionary(StringComparer.Ordinal), origin, new EntryInheritedVersion(origin));
    }

    private static SlotKey FindPeer(NodeCache<SlotValue> cache, int route, string prefix)
    {
        for (var i = 0; i < 65536; i++)
        {
            var key = new SlotKey(Key.Namespace, prefix + i.ToString(CultureInfo.InvariantCulture));
            if (cache.MutationGroupIndex(key) == route)
                return key;
        }

        throw new InvalidOperationException("No second key in the storage group.");
    }

    private static async Task<HashSet<SlotKey>> InventoryAsync(NodeCache<SlotValue> cache, CancellationToken cancellationToken)
    {
        var keys = new HashSet<SlotKey>();
        await foreach (var key in cache.Inventory.EnumerateRangeKeysAsync(0, UInt128.One << 64, true, cancellationToken))
            _ = keys.Add(key);
        return keys;
    }

    private static int PhysicalGroup(NodeCache<SlotValue> cache, PayloadStore storage)
    {
        if (storage.BackingStore is not { } store)
            return Key.GetHashCode() & (cache.Inventory.PartitionCount - 1);
        var lookup = new CacheLookupKey(Key.Namespace, Key.Key);
        using var encoded = new KeyedSlotIndex<SlotValue>.EncodedKey(in lookup, stackalloc byte[256]);
        return MemoryStore.OwnedRecords.GroupFor(store, encoded.Bytes);
    }

    private sealed class PausedEstimator : IEntrySizeEstimator<SlotValue>
    {
        internal Action? OnMeasure { get; set; }

        public long EstimateBytes(SlotKey key, SlotEntry<SlotValue> entry, bool payloadIsCounter)
        {
            OnMeasure?.Invoke();
            return entry.Version;
        }

        public long EstimateBytesForEncodedLength(SlotKey key, SlotEntry<SlotValue> entry, int knownEncodedLength) => entry.Version;

        public long EstimateBytesForMeasuredValue(SlotKey key, SlotEntry<SlotValue> entry, long measuredValue) => entry.Version;

        public bool HasUnknownPayloadMagnitude(SlotEntry<SlotValue> entry, bool isCounter) => false;

        public long MeasureValue(SlotValue value) => value.Integer;
    }
}
