using System;
using System.Collections.Generic;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Cache;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.Attributes;
using Squirix.Server.UnitTests.Support;
using Squirix.Testing;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Acorin;

/// <summary>Checks lookup, removal, eviction and snapshots while buckets are partially transferred.</summary>
[Immutable]
public sealed class NodeCacheGrowthTests : ServerUnitTestBase
{
    /// <summary>The insertion that crosses a growth threshold allocates only the first pages it needs.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task GrowthAllocatesBucketsOnDemand(CancellationToken cancellationToken)
    {
        const int threshold = 49_152;
        var cache = new NodeCache<string>(TimeProvider.System, new EntrySizeEstimator<string>());
        var value = new SlotEntry<string>("value");
        for (var i = 0; i < threshold; i++)
            cache.Set(SlotKey.Default(i.ToString(CultureInfo.InvariantCulture)), value, cancellationToken);

        var key = SlotKey.Default("trigger");
        var allocated = GC.GetAllocatedBytesForCurrentThread();
        cache.Set(key, value, cancellationToken);
        allocated = GC.GetAllocatedBytesForCurrentThread() - allocated;

        // An array of 131,072 references alone would consume at least 512 KiB.
        _ = await Assert.That(allocated).IsLessThan(256 * 1024L);
        _ = await Assert.That(cache.GetValue(key, cancellationToken).Value).IsEqualTo("value");
    }

    /// <summary>Eviction unlinks the original node even when its bucket is still in the previous generation.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task GrowthKeepsFifoVictimOrder(CancellationToken cancellationToken)
    {
        var cache = new NodeCache<string>(TimeProvider.System, new EntrySizeEstimator<string>(), new AdmissionBounds { Capacity = 49, Policy = ReplacementPolicy.Fifo });
        var keys = CollidingKeys(63);
        foreach (var key in keys)
            cache.Set(key, new SlotEntry<string>(key.Key), cancellationToken);

        var stats = cache;
        _ = await Assert.That(stats.EntryCount).IsEqualTo(49);
        for (var i = 0; i < keys.Length; i++)
            _ = await Assert.That(cache.GetValue(keys[i], cancellationToken).Found).IsEqualTo(i >= keys.Length - 49);
    }

    /// <summary>Old deadlines cannot list a replacement twice when it occupies a recycled slot with the same expiry.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ReclaimedSlotsListOnlyCurrentDeadlines(CancellationToken cancellationToken)
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UnixEpoch);
        var cache = new NodeCache<string>(clock, new EntrySizeEstimator<string>(), expiry: DeadlineAuthority.CommittedRecords);
        var keys = new SlotKey[800];
        var entry = new SlotEntry<string>("value", 1, null, TimeSpan.FromMinutes(1));
        for (var i = 0; i < keys.Length; i++)
        {
            keys[i] = SlotKey.Default(i.ToString(CultureInfo.InvariantCulture));
            cache.Set(keys[i], entry, cancellationToken);
        }

        // Keep both ends live while emptying entire interior pages.
        for (var i = 16; i < 784; i++)
            _ = await Assert.That(cache.Remove(keys[i], cancellationToken)).IsTrue();

        clock.Advance(TimeSpan.FromMinutes(1));
        var due = cache.ListExpired(clock.GetUtcNow().UtcDateTime, keys.Length, static _ => true);
        _ = await Assert.That(due.Count).IsEqualTo(32);
        for (var i = 0; i < 16; i++)
        {
            _ = await Assert.That(due).Contains(keys[i]);
            _ = await Assert.That(due).Contains(keys[784 + i]);
        }

        // Leave stale heap items in place while filling the retired pages again.
        var renewed = new SlotEntry<string>("renewed", 2, null, TimeSpan.FromMinutes(1));
        for (var i = 16; i < 784; i++)
            cache.Set(keys[i], renewed, cancellationToken);
        for (var i = 16; i < 784; i++)
            _ = cache.Remove(keys[i], cancellationToken);
        for (var i = 16; i < 784; i++)
            cache.Set(keys[i], renewed, cancellationToken);

        clock.Advance(TimeSpan.FromMinutes(1));
        due = cache.ListExpired(clock.GetUtcNow().UtcDateTime, keys.Length * 2, static _ => true);
        _ = await Assert.That(due.Count).IsEqualTo(keys.Length);
        _ = await Assert.That(new HashSet<SlotKey>(due).SetEquals(keys)).IsTrue();
    }

    /// <summary>Renewing one colliding key preserves it while the deadline index removes due nodes in either table.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task RenewalAndExpiryDuringGrowth(CancellationToken cancellationToken)
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UnixEpoch);
        var cache = new NodeCache<string>(clock, new EntrySizeEstimator<string>());
        var keys = CollidingKeys(63);
        for (var i = 0; i < 49; i++)
        {
            var ttl = i is 0 or 1 or 48 ? TimeSpan.FromSeconds(5) : TimeSpan.FromDays(1);
            cache.Set(keys[i], new SlotEntry<string>(keys[i].Key, 1, null, ttl), cancellationToken);
        }

        _ = await Assert.That(cache.Touch(keys[1], TimeSpan.FromMinutes(1), cancellationToken)).IsTrue();
        clock.Advance(TimeSpan.FromSeconds(5));
        _ = await Assert.That(cache.RemoveExpired()).IsEqualTo(2);
        _ = await Assert.That(cache.GetValue(keys[0], cancellationToken).Found).IsFalse();
        _ = await Assert.That(cache.GetValue(keys[48], cancellationToken).Found).IsFalse();
        _ = await Assert.That(cache.GetValue(keys[1], cancellationToken).Value).IsEqualTo(keys[1].Key);
    }

    /// <summary>Only the latest occupant may expire after partially reused pages promote their lifetime metadata.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ReuseKeepsOtherSlotLifetimes(CancellationToken cancellationToken)
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UnixEpoch);
        var cache = new NodeCache<string>(clock, new EntrySizeEstimator<string>());
        var keys = CollidingKeys(63);
        var shortLived = new SlotEntry<string>("old", 1, null, TimeSpan.FromSeconds(1));
        var longLived = new SlotEntry<string>("new", 1, null, TimeSpan.FromDays(1));
        for (var i = 0; i < keys.Length; i++)
            cache.Set(keys[i], shortLived, cancellationToken);
        foreach (var index in new[] { 35, 33, 35 })
        {
            _ = await Assert.That(cache.Remove(keys[index], cancellationToken)).IsTrue();
            cache.Set(keys[index], longLived, cancellationToken);
        }

        clock.Advance(TimeSpan.FromSeconds(2));
        _ = await Assert.That(cache.RemoveExpired()).IsEqualTo(keys.Length - 2);
        _ = await Assert.That(cache.GetValue(keys[33], cancellationToken).Value).IsEqualTo("new");
        _ = await Assert.That(cache.GetValue(keys[35], cancellationToken).Value).IsEqualTo("new");
    }

    /// <summary>Deletes across a wrapped probe cluster preserve its survivors through shrink and refill.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ShrinkAndRefillPreserveCollidingKeys(CancellationToken cancellationToken)
    {
        var keys = CollidingKeys(63);
        var cache = new NodeCache<string>(TimeProvider.System, new EntrySizeEstimator<string>());
        foreach (var key in keys)
            cache.Set(key, new SlotEntry<string>(key.Key), cancellationToken);

        for (var i = 0; i < keys.Length; i++)
        {
            if (i % 7 != 0)
                _ = await Assert.That(cache.Remove(keys[i], cancellationToken)).IsTrue();
        }

        for (var i = 0; i < keys.Length; i++)
        {
            var found = cache.GetValue(keys[i], cancellationToken);
            _ = await Assert.That(found.Found).IsEqualTo(i % 7 == 0);
            _ = await Assert.That(cache.TryAdd(keys[i], new SlotEntry<string>("new"), cancellationToken)).IsEqualTo(i % 7 != 0);
        }

        for (var i = 0; i < keys.Length; i++)
            _ = await Assert.That(cache.GetValue(keys[i], cancellationToken).Value).IsEqualTo(i % 7 == 0 ? keys[i].Key : "new");
    }

    /// <summary>Both generations retain unique, recoverable entries when many keys start in the same bucket.</summary>
    /// <param name="bucket">The target bucket in a 64-bucket index.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments(0)]
    [Arguments(63)]
    public async Task SnapshotPreservesBothGenerations(int bucket, CancellationToken cancellationToken)
    {
        var cache = new NodeCache<string>(TimeProvider.System, new EntrySizeEstimator<string>());
        var keys = CollidingKeys(bucket);
        for (var i = 0; i < 49; i++)
            cache.Set(keys[i], new SlotEntry<string>(keys[i].Key, i + 1), cancellationToken);

        _ = await Assert.That(cache.TryAdd(keys[0], new SlotEntry<string>("duplicate"), cancellationToken)).IsFalse();
        _ = await Assert.That(cache.Remove(keys[4], cancellationToken)).IsTrue();
        _ = await Assert.That(cache.Remove(keys[48], cancellationToken)).IsTrue();
        _ = await Assert.That(cache.TryAdd(keys[4], new SlotEntry<string>("reinserted", 99), cancellationToken)).IsTrue();
        var restored = new NodeCache<string>(TimeProvider.System, new EntrySizeEstimator<string>());
        var seen = new HashSet<SlotKey>();
        await foreach (var (key, entry) in cache.EnumerateLiveAsync(cancellationToken))
        {
            _ = await Assert.That(seen.Add(key)).IsTrue();
            await restored.InsertRecoveryAsync(key, entry, cancellationToken);
        }

        _ = await Assert.That(seen.Count).IsEqualTo(48);
        for (var i = 0; i < 48; i++)
        {
            var entry = restored.GetEntry(keys[i], cancellationToken);
            _ = await Assert.That(entry?.Value).IsEqualTo(i == 4 ? "reinserted" : keys[i].Key);
            _ = await Assert.That(entry?.Version).IsEqualTo(i == 4 ? 99L : i + 1L);
        }

        _ = await Assert.That(restored.GetValue(keys[48], cancellationToken).Found).IsFalse();
        var before = cache;
        var after = restored;
        _ = await Assert.That(before.EstimatedBytes).IsEqualTo(after.EstimatedBytes);
    }

    private static SlotKey[] CollidingKeys(int bucket)
    {
        var keys = new SlotKey[52];
        var count = 0;
        var candidate = 0;
        while (count < keys.Length)
        {
            var key = SlotKey.Default((candidate++).ToString(CultureInfo.InvariantCulture));
            if (unchecked(key.GetHashCode() * -0x61C88647) >>> 26 == bucket)
                keys[count++] = key;
        }

        return keys;
    }
}
