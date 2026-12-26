using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Cache;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.Attributes;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Acorin;

/// <summary>
/// Unit tests for cache eviction policies (LRU and FIFO).
/// Verifies that items are evicted according to the configured capacity and policy.
/// </summary>
[Immutable]
public sealed class EvictionTests : ServerUnitTestBase
{
    /// <summary>Activation assigns capacity to the committed target even while routing still points at the source.</summary>
    /// <param name="collocated">Whether the old copy already occupies this cache.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task ActivationMovesCapacityBeforePublication(bool collocated, CancellationToken token)
    {
        var source = new EntryOrigin(Guid.NewGuid(), 1);
        var target = new EntryOrigin(Guid.NewGuid(), 2);
        var moved = SlotKey.Default("moved");
        var sourceKey = SlotKey.Default("source");
        var targetKey = SlotKey.Default("target");
        var cache = new NodeCache<int>(
            TimeProvider.System,
            null,
            new AdmissionBounds { Capacity = 1, Policy = ReplacementPolicy.Fifo },
            DeadlineAuthority.CommittedRecords,
            (_, key) => (string.Equals(key, targetKey.Key, StringComparison.Ordinal) ? target : source).Group.ToString("N"));
        var entry = new SlotEntry<int>(42) { ReplicaOrigin = source };
        if (collocated)
            cache.Set(moved, entry, token);

        var activated = new SlotEntry<int>(entry.Value, entry.Version, entry.ExpiresUtc, entry.Expiration, entry.Tags)
        {
            ReplicaOrigin = target,
            InheritedVersion = new EntryInheritedVersion(source),
        };
        cache.Set(moved, activated, token);
        cache.Set(moved, activated, token);
        _ = await Assert.That(cache.SelectCapacityVictim(sourceKey)).IsNull();
        _ = await Assert.That(cache.SelectCapacityVictim(targetKey)).IsEqualTo(moved);
        _ = await Assert.That(cache.GetValue(moved, token).Value).IsEqualTo(42);
        _ = await Assert.That(cache.Remove(moved, token)).IsTrue();
        _ = await Assert.That(cache.SelectCapacityVictim(targetKey)).IsNull();
    }

    /// <summary>Equal keys, cache names and owners each retain independent capacity scopes.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task CapacityIsLocalToCacheAndOwner(CancellationToken cancellationToken)
    {
        var options = new AdmissionBounds { Capacity = 1 };
        var cache = new NodeCache<int>(TimeProvider.System, new EntrySizeEstimator<int>(), options, groupForKey: static (_, key) => key[..1]);
        var one = new SlotKey("one", "a1");
        var otherOwner = new SlotKey("one", "b1");
        var otherCache = new SlotKey("two", "a1");
        var replacement = new SlotKey("one", "a2");
        var value = new SlotEntry<int> { Value = 17 };
        foreach (var key in new[] { one, otherOwner, otherCache, replacement })
            cache.Set(key, value, cancellationToken);

        _ = await Assert.That(cache.GetValue(one, cancellationToken).Found).IsFalse();
        foreach (var key in new[] { otherOwner, otherCache, replacement })
            _ = await Assert.That(cache.GetValue(key, cancellationToken).Value).IsEqualTo(17);
    }

    /// <summary>
    /// Ensures that when <see cref="ReplacementPolicy.Fifo" /> is active,
    /// the oldest inserted entry is evicted once capacity is exceeded,
    /// regardless of subsequent accesses.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task FifoPolicyEvictsOldestInserted(CancellationToken cancellationToken)
    {
        var cache = new NodeCache<int>(TimeProvider.System, new EntrySizeEstimator<int>(), new AdmissionBounds { Capacity = 2, Policy = ReplacementPolicy.Fifo });

        cache.Set(SlotKey.Default("a"), new SlotEntry<int> { Value = 1 }, cancellationToken);
        cache.Set(SlotKey.Default("b"), new SlotEntry<int> { Value = 2 }, cancellationToken);

        // Access should NOT affect FIFO order
        _ = cache.GetValue(SlotKey.Default("a"), cancellationToken);

        cache.Set(SlotKey.Default("c"), new SlotEntry<int> { Value = 3 }, cancellationToken);

        // Oldest ("a") should be evicted
        _ = await Assert.That(cache.GetValue(SlotKey.Default("a"), cancellationToken).Found).IsFalse();
        _ = await Assert.That(cache.GetValue(SlotKey.Default("b"), cancellationToken).Found).IsTrue();
        _ = await Assert.That(cache.GetValue(SlotKey.Default("c"), cancellationToken).Found).IsTrue();
    }

    /// <summary>
    /// Ensures that re-Set of an existing key in FIFO mode does not change eviction order;
    /// the oldest inserted entry is still evicted regardless of re-Set.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task FifoResSetDoesNotRefreshPosition(CancellationToken cancellationToken)
    {
        var cache = new NodeCache<int>(TimeProvider.System, new EntrySizeEstimator<int>(), new AdmissionBounds { Capacity = 2, Policy = ReplacementPolicy.Fifo });

        cache.Set(SlotKey.Default("a"), new SlotEntry<int> { Value = 1 }, cancellationToken);
        cache.Set(SlotKey.Default("b"), new SlotEntry<int> { Value = 2 }, cancellationToken);

        // Re-Set "a" — should NOT affect FIFO order
        cache.Set(SlotKey.Default("a"), new SlotEntry<int> { Value = 10 }, cancellationToken);

        cache.Set(SlotKey.Default("c"), new SlotEntry<int> { Value = 3 }, cancellationToken);

        // Oldest ("a") should still be evicted
        _ = await Assert.That(cache.GetValue(SlotKey.Default("a"), cancellationToken).Found).IsFalse();
        _ = await Assert.That(cache.GetValue(SlotKey.Default("b"), cancellationToken).Found).IsTrue();
        _ = await Assert.That(cache.GetValue(SlotKey.Default("c"), cancellationToken).Found).IsTrue();
    }

    /// <summary>
    /// Ensures that when <see cref="ReplacementPolicy.Lfu" /> is active, the least frequently used entry is evicted once capacity is
    /// exceeded.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task LfuPolicyEvictsLeastFrequentlyUsed(CancellationToken cancellationToken)
    {
        const int reads = 2;
        var a = SlotKey.Default("a");
        var b = SlotKey.Default("b");
        var cache = new NodeCache<int>(TimeProvider.System, new EntrySizeEstimator<int>(), new AdmissionBounds { Capacity = 2, Policy = ReplacementPolicy.Lfu });
        cache.Set(a, new SlotEntry<int> { Value = 1 }, cancellationToken);
        cache.Set(b, new SlotEntry<int> { Value = 2 }, cancellationToken);
        for (var i = 0; i < reads; i++)
            _ = cache.GetValue(a, cancellationToken);

        // The write and two reads give "a" frequency 3; "b" and the newcomer "c" have 1, and the older "b" goes first among equals.
        cache.Set(SlotKey.Default("c"), new SlotEntry<int> { Value = 3 }, cancellationToken);

        _ = await Assert.That(cache.GetValue(a, cancellationToken).Value).IsEqualTo(1);
        _ = await Assert.That(cache.GetValue(b, cancellationToken).Found).IsFalse();
        _ = await Assert.That(cache.GetValue(SlotKey.Default("c"), cancellationToken).Found).IsTrue();
    }

    /// <summary>The oldest minimum wins ties; a newcomer is rejected when every older key is more frequent.</summary>
    /// <param name="touchExisting">Whether both existing entries have been read.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task LfuPreservesMinimumAndTieOrder(bool touchExisting, CancellationToken cancellationToken)
    {
        var cache = new NodeCache<int>(TimeProvider.System, new EntrySizeEstimator<int>(), new AdmissionBounds { Capacity = 2, Policy = ReplacementPolicy.Lfu });
        var a = SlotKey.Default("a");
        var b = SlotKey.Default("b");
        var c = SlotKey.Default("c");
        cache.Set(a, new SlotEntry<int> { Value = 1 }, cancellationToken);
        cache.Set(b, new SlotEntry<int> { Value = 2 }, cancellationToken);
        if (touchExisting)
        {
            _ = cache.GetValue(a, cancellationToken);
            _ = cache.GetValue(b, cancellationToken);
        }

        cache.Set(c, new SlotEntry<int> { Value = 3 }, cancellationToken);

        _ = await Assert.That(cache.GetValue(a, cancellationToken).Found).IsEqualTo(touchExisting);
        _ = await Assert.That(cache.GetValue(b, cancellationToken).Found).IsTrue();
        _ = await Assert.That(cache.GetValue(c, cancellationToken).Found).IsEqualTo(!touchExisting);
    }

    /// <summary>A removed and reinserted key becomes an eviction candidate again.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task LfuReinsertStartsWithOneAccess(CancellationToken cancellationToken)
    {
        var cache = new NodeCache<int>(TimeProvider.System, new EntrySizeEstimator<int>(), new AdmissionBounds { Capacity = 2, Policy = ReplacementPolicy.Lfu });
        var a = SlotKey.Default("a");
        var b = SlotKey.Default("b");
        var c = SlotKey.Default("c");
        var entry = new SlotEntry<int> { Value = 1 };
        cache.Set(a, entry, cancellationToken);
        cache.Set(b, entry, cancellationToken);
        _ = cache.GetValue(a, cancellationToken);
        cache.Set(b, entry, cancellationToken);
        _ = cache.Remove(a, cancellationToken);
        cache.Set(a, entry, cancellationToken);
        cache.Set(c, entry, cancellationToken);

        _ = await Assert.That(cache.GetValue(a, cancellationToken).Found).IsFalse();
        _ = await Assert.That(cache.GetValue(b, cancellationToken).Found).IsTrue();
        _ = await Assert.That(cache.GetValue(c, cancellationToken).Found).IsTrue();
    }

    /// <summary>
    /// Ensures that when <see cref="ReplacementPolicy.Lru" /> is active (default),
    /// the least recently used entry is evicted once capacity is exceeded.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task LruPolicyEvictsLeastRecentlyUsed(CancellationToken cancellationToken)
    {
        var cache = new NodeCache<int>(TimeProvider.System, new EntrySizeEstimator<int>(), new AdmissionBounds { Capacity = 2 }); // Policy defaults to LRU

        cache.Set(SlotKey.Default("a"), new SlotEntry<int> { Value = 1 }, cancellationToken);
        cache.Set(SlotKey.Default("b"), new SlotEntry<int> { Value = 2 }, cancellationToken);

        // Touch "a" to make it most recently used
        _ = await Assert.That(cache.GetValue(SlotKey.Default("a"), cancellationToken).Value).IsEqualTo(1);

        // Insert third; should evict least recently used = "b"
        cache.Set(SlotKey.Default("c"), new SlotEntry<int> { Value = 3 }, cancellationToken);

        _ = await Assert.That(cache.GetValue(SlotKey.Default("a"), cancellationToken).Found).IsTrue();
        _ = await Assert.That(cache.GetValue(SlotKey.Default("b"), cancellationToken).Found).IsFalse();
        _ = await Assert.That(cache.GetValue(SlotKey.Default("c"), cancellationToken).Found).IsTrue();
    }

    /// <summary>
    /// Ensures that repeated LRU hits move each entry to the front of the eviction order, so the order they leave still evicts the least
    /// recently used entry.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task LruRepeatedHitsKeepRecencyOrder(CancellationToken cancellationToken)
    {
        const int calls = 1000;
        var a = SlotKey.Default("a");
        var b = SlotKey.Default("b");
        var cache = new NodeCache<int>(TimeProvider.System, new EntrySizeEstimator<int>(), new AdmissionBounds { Capacity = 2 });
        cache.Set(a, new SlotEntry<int> { Value = 1 }, cancellationToken);
        cache.Set(b, new SlotEntry<int> { Value = 2 }, cancellationToken);
        for (var i = 0; i < calls; i++)
            _ = cache.GetValue((i & 1) == 0 ? a : b, cancellationToken);

        // "b" was read last, so "a" is the least recently used.
        cache.Set(SlotKey.Default("c"), new SlotEntry<int> { Value = 3 }, cancellationToken);

        _ = await Assert.That(cache.GetValue(a, cancellationToken).Found).IsFalse();
        _ = await Assert.That(cache.GetValue(b, cancellationToken).Value).IsEqualTo(2);
    }

    /// <summary>
    /// Ensures that re-Set of an existing key refreshes its LRU position so it is not evicted
    /// as the least recently used entry immediately after the write.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task LruResSetRefreshesPosition(CancellationToken cancellationToken)
    {
        var cache = new NodeCache<int>(TimeProvider.System, new EntrySizeEstimator<int>(), new AdmissionBounds { Capacity = 2 });

        cache.Set(SlotKey.Default("a"), new SlotEntry<int> { Value = 1 }, cancellationToken);
        cache.Set(SlotKey.Default("b"), new SlotEntry<int> { Value = 2 }, cancellationToken);

        // Re-Set "a" to refresh its LRU position to most recently used
        cache.Set(SlotKey.Default("a"), new SlotEntry<int> { Value = 10 }, cancellationToken);

        // Insert third; should evict "b" (least recently used), not "a"
        cache.Set(SlotKey.Default("c"), new SlotEntry<int> { Value = 3 }, cancellationToken);

        var a = cache.GetValue(SlotKey.Default("a"), cancellationToken);
        _ = await Assert.That(a.Found).IsTrue();
        _ = await Assert.That(a.Value).IsEqualTo(10);
        _ = await Assert.That(cache.GetValue(SlotKey.Default("b"), cancellationToken).Found).IsFalse();
        _ = await Assert.That(cache.GetValue(SlotKey.Default("c"), cancellationToken).Found).IsTrue();
    }

    /// <summary>Removing the last entry from a retired allocation does not discard the receiving group's capacity tracking.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task RetiredKeyRemovalKeepsTargetCapacity(CancellationToken token)
    {
        var movedOwner = "source";
        var moved = SlotKey.Default("moved");
        var target = SlotKey.Default("existing");
        var newcomer = SlotKey.Default("newcomer");
        var cache = new NodeCache<int>(
            TimeProvider.System,
            null,
            new AdmissionBounds { Capacity = 1, Policy = ReplacementPolicy.Fifo },
            groupForKey: (_, key) => string.Equals(key, moved.Key, StringComparison.Ordinal) ? movedOwner : "target");
        cache.Set(moved, new SlotEntry<int> { Value = 1 }, token);
        cache.Set(target, new SlotEntry<int> { Value = 2 }, token);

        movedOwner = "target";
        _ = await Assert.That(cache.Remove(moved, token)).IsTrue();
        cache.Set(newcomer, new SlotEntry<int> { Value = 3 }, token);

        _ = await Assert.That(cache.GetValue(target, token).Found).IsFalse();
        _ = await Assert.That(cache.GetValue(newcomer, token).Value).IsEqualTo(3);
    }
}
