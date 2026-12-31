using System;
using System.Collections.Generic;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Cache;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.Core;
using Squirix.Server.Node.App;
using Squirix.Server.UnitTests.Support;
using Squirix.Testing;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.App;

/// <summary>Checks bounded journal histories against physical slot inventory and fresh replay.</summary>
public sealed class CapacityHistoryTests : IsolatedStorageTestBase
{
    private const int Burst = 32;
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(20);

    /// <summary>Queue a full burst behind the final slot or across two existing FIFO members.</summary>
    /// <param name="replace">Whether the burst replaces existing members.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ContendedHistory(bool replace, CancellationToken token)
    {
        await using var journal = await StallableJournal.CreateAsync(Dir, true, token);
        ICacheOwner<StoredValue> owner = Indexed(TimeProvider.System);
        var cache = CapacityWriteTests.Writes(journal.Journal, owner);
        await CapacityWriteTests.PutAsync(cache, Key(0), 0, token);
        if (replace)
            await CapacityWriteTests.PutAsync(cache, Key(1), 1, token);

        var pending = new Task[Burst];
        journal.Writer.Flush.Arm();
        try
        {
            for (var i = 0; i < Burst; i++)
            {
                pending[i] = replace
                    ? ReplaceAsync(i)
                    : CapacityWriteTests.PutAsync(cache, Key(i + 1), i + 1, token);
                if (i == 0)
                    await journal.Writer.Flush.Entered.WaitAsync(Bound, TimeProvider.System, token);
            }

            _ = await Assert.That(journal.Journal.ReadyQueue.Outstanding).IsEqualTo(replace ? 2 : 1);
            _ = await Assert.That(owner.EntryCount).IsEqualTo(replace ? 2 : 1);
            _ = await Assert.That(Array.TrueForAll(pending, static task => !task.IsCompleted)).IsTrue();
        }
        finally
        {
            journal.Writer.Flush.Release();
        }

        await Task.WhenAll(pending).WaitAsync(Bound, TimeProvider.System, token);
        _ = await Assert.That(journal.Journal.ReadyQueue.Outstanding).IsEqualTo(0);
        await journal.ShutdownAsync();
        await CheckRecordsAsync(replace, token);
        var left = replace ? 0 : Burst - 1;
        var right = replace ? 1 : Burst;
        await CheckBothAsync(owner, TimeProvider.System, (left, Burst - 1), (right, Burst), token);
        return;

        async Task ReplaceAsync(int index)
        {
            var entry = new NodeCacheEntry<StoredValue>(StoredValue.FromInteger(index + 1), 1);
            _ = await Assert.That(await cache.TryReplaceEntryAsync(string.Empty, Key(index % 2), entry, token)).IsTrue();
        }
    }

    /// <summary>The selected FIFO victim expires during sync. Its removal must not displace another resident.</summary>
    /// <param name="sweep">Whether the deadline worker removes the expired entry before apply.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task VictimExpiresDuringSync(bool sweep, CancellationToken token)
    {
        var clock = new FakeTimeProvider(new DateTimeOffset(2035, 1, 1, 0, 0, 0, TimeSpan.Zero));
        await using var journal = await StallableJournal.CreateAsync(Dir, clock, token);
        ICacheOwner<StoredValue> owner = Indexed(clock);
        var cache = CapacityWriteTests.Writes(journal.Journal, owner);
        var entry = new NodeCacheEntry<StoredValue>(StoredValue.FromInteger(0), 1, clock.GetUtcNow().UtcDateTime.AddSeconds(1));
        await cache.SetEntryAsync(string.Empty, Key(0), entry, token);
        await CapacityWriteTests.PutAsync(cache, Key(1), 1, token);
        journal.Writer.Flush.Arm();
        var put = CapacityWriteTests.PutAsync(cache, Key(2), 2, token);
        try
        {
            await journal.Writer.Flush.Entered.WaitAsync(Bound, TimeProvider.System, token);
            clock.Advance(TimeSpan.FromSeconds(2));
            if (sweep)
                _ = await Assert.That(owner.ExpiredKeys.RemoveExpired()).IsEqualTo(1);
            _ = await Assert.That(owner.EntryCount).IsEqualTo(sweep ? 1 : 2);
        }
        finally
        {
            journal.Writer.Flush.Release();
        }

        await put.WaitAsync(Bound, TimeProvider.System, token);
        await journal.ShutdownAsync();
        using var records = WalTestJournal.Replay(Dir, token).GetEnumerator();
        for (var i = 0; i < 3; i++)
        {
            _ = await Assert.That(records.MoveNext()).IsTrue();
            _ = await Assert.That(records.Current.Key).IsEqualTo(Key(i));
            _ = await Assert.That(records.Current.EvictedKey).IsEqualTo(i == 2 ? Key(0).Key : null);
        }

        _ = await Assert.That(records.MoveNext()).IsFalse();
        await CheckBothAsync(owner, clock, (1, 1), (2, 2), token);
    }

    /// <summary>Repeated committed replacements on independent segments must finish before the compactor resumes.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task CompactionIsolation(CancellationToken token)
    {
        using var payloads = CapacityWriteTests.Storage(Dir);
        var store = payloads.BackingStore!;
        var segment = SeedCompaction(store);
        var owner = CapacityWriteTests.Owner(payloads);
        await using var journal = await StallableJournal.CreateAsync(Dir, true, token);
        var cache = CapacityWriteTests.Writes(journal.Journal, owner);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var release = new ManualResetEventSlim();
        segment.BeforeScratchCandidateWrite = () =>
        {
            _ = entered.TrySetResult();
            if (!release.Wait(Bound, CancellationToken.None))
                throw new TimeoutException("Compaction was not released.");
        };
        var compact = Task.Factory.StartNew(() => MemoryStore.ScratchMaintenance.Run(store, 0), CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);
        try
        {
            await entered.Task.WaitAsync(Bound, TimeProvider.System, token);
            for (var i = 0; i < 9; i++)
            {
                var bytes = new byte[128 << 10];
                bytes[^1] = byte.CreateChecked(i);
                var entry = new NodeCacheEntry<StoredValue>(StoredValue.FromBinary(bytes), 1);
                await cache.SetEntryAsync(string.Empty, Key(i % 3), entry, token).AsTask().WaitAsync(Bound, TimeProvider.System, token);
            }

            _ = await Assert.That(compact.IsCompleted).IsFalse();
            _ = await Assert.That(journal.Journal.ReadyQueue.Outstanding).IsEqualTo(0);
        }
        finally
        {
            release.Set();
            var result = await compact.WaitAsync(Bound, TimeProvider.System, token);
            segment.BeforeScratchCandidateWrite = null;
            _ = await Assert.That(result.Published).IsTrue();
        }

        await journal.ShutdownAsync();
        var count = 0;
        foreach (var record in WalTestJournal.Replay(Dir, token))
        {
            _ = await Assert.That(record.Key).IsEqualTo(Key(count % 3));
            _ = await Assert.That(record.EvictedKey).IsEqualTo(count < 2 ? null : Key((count - 2) % 3).Key);
            count++;
        }

        _ = await Assert.That(count).IsEqualTo(9);
        await CheckSpillsAsync(owner, token);
        var recovered = await new JournalReplayKit(Dir).RecoverIntoAsync(Indexed(TimeProvider.System), TimeProvider.System, token);
        await CheckSpillsAsync(recovered, token);
    }

    private static DiskStore SeedCompaction(MemoryStore store)
    {
        var busy = new HashSet<DiskStore>();
        for (var i = 0; i < 3; i++)
            _ = busy.Add(CapacityWriteTests.Route(store, Key(i)).Segment);
        for (var i = 0; i <= byte.MaxValue; i++)
        {
            var key = byte.CreateChecked(i);
            var hash = MemoryStore.OwnedRecords.Hash(store, [key]);
            var segment = MemoryStore.ScratchMaintenance.Segment(store, hash);
            if (busy.Contains(segment))
                continue;
            segment.Set(hash, [key], "old"u8, 0);
            segment.Set(hash, [key], "live"u8, 0);
            return segment;
        }

        throw new InvalidOperationException("No independent scratch segment.");
    }

    private static async Task CheckSpillsAsync(ICacheOwner<StoredValue> owner, CancellationToken token)
    {
        _ = await Assert.That(owner.EntryCount).IsEqualTo(2);
        _ = await Assert.That(owner.GetEntry(Key(0), token)).IsNull();
        var remaining = new Dictionary<CacheKey, byte> { [Key(1)] = 7, [Key(2)] = 8 };
        await foreach (var (key, entry) in owner.Inventory.EnumerateSlotAsync(RedisHashSlot.GetSlot(Key(0).Key), token))
        {
            _ = await Assert.That(remaining.Remove(key, out var marker)).IsTrue();
            var bytes = new byte[128 << 10];
            bytes[^1] = marker;
            _ = await Assert.That(entry.Value.Memory.Span.SequenceEqual(bytes)).IsTrue();
            _ = await Assert.That(owner.GetEntry(key, token)!.Value.Memory.Span.SequenceEqual(bytes)).IsTrue();
        }

        _ = await Assert.That(remaining.Count).IsEqualTo(0);
    }

    private static CacheKey Key(int index) => new("history", "{capacity}" + index.ToString(CultureInfo.InvariantCulture));

    private static AcorinCacheAdapter<StoredValue> Indexed(TimeProvider clock) =>
        new(
            new NodeCache<SlotValue>(clock, new EntrySizeEstimator<SlotValue>(), (null, true), new AdmissionBounds { Capacity = 2, Policy = ReplacementPolicy.Fifo }),
            clock);

    private static async Task CheckInventoryAsync(ICacheOwner<StoredValue> owner, Dictionary<CacheKey, long> expected, CancellationToken token)
    {
        _ = await Assert.That(owner.EntryCount).IsEqualTo(expected.Count);
        var seen = new HashSet<CacheKey>();
        await foreach (var (key, entry) in owner.Inventory.EnumerateSlotAsync(RedisHashSlot.GetSlot(Key(0).Key), token))
        {
            _ = await Assert.That(seen.Add(key)).IsTrue();
            _ = await Assert.That(entry.Value.Integer).IsEqualTo(expected[key]);
            _ = await Assert.That(entry.Version).IsEqualTo(1L);
            _ = await Assert.That(owner.GetEntry(key, token)?.Value.Integer).IsEqualTo(expected[key]);
        }

        _ = await Assert.That(seen.Count).IsEqualTo(expected.Count);
    }

    private async Task CheckBothAsync(ICacheOwner<StoredValue> owner, TimeProvider clock, (int Key, long Value) first, (int Key, long Value) second, CancellationToken token)
    {
        var expected = new Dictionary<CacheKey, long> { [Key(first.Key)] = first.Value, [Key(second.Key)] = second.Value };
        await CheckInventoryAsync(owner, expected, token);
        var recovered = await new JournalReplayKit(Dir).RecoverIntoAsync(Indexed(clock), clock, token);
        await CheckInventoryAsync(recovered, expected, token);
    }

    private async Task CheckRecordsAsync(bool replace, CancellationToken token)
    {
        var index = 0;
        var counts = new int[2];
        foreach (var record in WalTestJournal.Replay(Dir, token))
        {
            if (replace)
            {
                var member = record.Key == Key(0) ? 0 : 1;
                _ = await Assert.That(record.Key).IsEqualTo(Key(member));
                counts[member]++;
            }
            else
            {
                _ = await Assert.That(record.Key).IsEqualTo(Key(index));
            }

            _ = await Assert.That(record.EvictedKey).IsEqualTo(!replace && index >= 2 ? Key(index - 2).Key : null);
            index++;
        }

        _ = await Assert.That(index).IsEqualTo(Burst + (replace ? 2 : 1));
        if (replace)
        {
            _ = await Assert.That(counts[0]).IsEqualTo(1 + (Burst / 2));
            _ = await Assert.That(counts[1]).IsEqualTo(1 + (Burst / 2));
        }
    }
}
