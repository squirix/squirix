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

/// <summary>
/// Under <see cref="DeadlineAuthority.CommittedRecords" /> the cache lists the keys past their deadline from a deadline index, earliest
/// first, without walking the stored entries; a key stays listed until a committed record removes it or its deadline moves (#1031).
/// </summary>
[Immutable]
public sealed class ExpiredKeyListingTests : ServerUnitTestBase
{
    private static readonly DateTimeOffset Start = new(2030, 1, 1, 0, 0, 0, TimeSpan.Zero);

    /// <summary>A key whose deadline moved, lost its deadline, or left the cache is not listed under its old deadline.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ChangedEntriesAreNotListed(CancellationToken cancellationToken)
    {
        var (cache, clock) = Create(DeadlineAuthority.CommittedRecords);
        foreach (var key in new[] { "touched", "persisted", "removed", "rewritten", "kept" })
            Set(cache, key, TimeSpan.FromSeconds(1), cancellationToken);

        _ = cache.Touch(SlotKey.Default("touched"), TimeSpan.FromHours(1), cancellationToken);
        _ = cache.RemoveExpiration(SlotKey.Default("persisted"), cancellationToken);
        _ = cache.Remove(SlotKey.Default("removed"), cancellationToken);
        Set(cache, "rewritten", TimeSpan.FromHours(1), cancellationToken);
        clock.Advance(TimeSpan.FromSeconds(5));

        var listed = cache.ListExpired(clock.GetUtcNow().UtcDateTime, 10, static _ => true);

        _ = await Assert.That(string.Join(',', Keys(listed))).IsEqualTo("kept");
    }

    /// <summary>Listing merges both deadline queues in order while bulk deletion and slot reuse compact the index.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task DueOrderSurvivesBulkDeletion(CancellationToken cancellationToken)
    {
        var (cache, clock) = Create(DeadlineAuthority.CommittedRecords);
        for (var i = 0; i < 2048; i++)
            Set(cache, i.ToString(CultureInfo.InvariantCulture), TimeSpan.FromSeconds(i + 1), cancellationToken);
        for (var i = 510; i < 2048; i++)
            _ = cache.Remove(SlotKey.Default(i.ToString(CultureInfo.InvariantCulture)), cancellationToken);

        _ = cache.Remove(SlotKey.Default("40"), cancellationToken);
        Set(cache, "40", TimeSpan.FromDays(1), cancellationToken);
        Set(cache, "new", TimeSpan.FromMilliseconds(40500), cancellationToken);
        clock.Advance(TimeSpan.FromSeconds(50));

        var keys = Keys(cache.ListExpired(clock.GetUtcNow().UtcDateTime, 64, static _ => true));
        _ = await Assert.That(keys.Length).IsEqualTo(50);
        for (var i = 0; i < keys.Length; i++)
            _ = await Assert.That(keys[i]).IsEqualTo(i == 40 ? "new" : i.ToString(CultureInfo.InvariantCulture));
    }

    /// <summary>
    /// A listed key stays due, and a key the filter skips stays due too, behind the keys due before it was skipped: only a committed record
    /// removes an expired entry.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ListingLeavesKeysDue(CancellationToken cancellationToken)
    {
        var (cache, clock) = Create(DeadlineAuthority.CommittedRecords);
        Set(cache, "a", TimeSpan.FromSeconds(1), cancellationToken);
        Set(cache, "b", TimeSpan.FromSeconds(2), cancellationToken);
        clock.Advance(TimeSpan.FromSeconds(5));
        var now = clock.GetUtcNow().UtcDateTime;

        var skipped = cache.ListExpired(now, 10, static key => !string.Equals(key.Key, "a", StringComparison.Ordinal));
        var again = cache.ListExpired(now, 10, static _ => true);

        _ = await Assert.That(string.Join(',', Keys(skipped))).IsEqualTo("b");
        _ = await Assert.That(string.Join(',', Keys(again))).IsEqualTo("b,a");
    }

    /// <summary>Only the keys past their deadline are listed, earliest deadline first, at most the number asked for.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ListsDueKeysEarliestFirst(CancellationToken cancellationToken)
    {
        var (cache, clock) = Create(DeadlineAuthority.CommittedRecords);
        Set(cache, "late", TimeSpan.FromSeconds(3), cancellationToken);
        Set(cache, "early", TimeSpan.FromSeconds(1), cancellationToken);
        Set(cache, "live", TimeSpan.FromHours(1), cancellationToken);
        cache.Set(SlotKey.Default("forever"), new SlotEntry<object?>("v"), cancellationToken);
        clock.Advance(TimeSpan.FromSeconds(5));

        var all = cache.ListExpired(clock.GetUtcNow().UtcDateTime, 10, static _ => true);
        var first = cache.ListExpired(clock.GetUtcNow().UtcDateTime, 1, static _ => true);

        _ = await Assert.That(string.Join(',', Keys(all))).IsEqualTo("early,late");
        _ = await Assert.That(string.Join(',', Keys(first))).IsEqualTo("early");
    }

    /// <summary>A cache whose local clock decides expiry keeps no expired entry, so it lists none.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task LocalClockCacheListsNone(CancellationToken cancellationToken)
    {
        var (cache, clock) = Create(DeadlineAuthority.LocalClock);
        Set(cache, "a", TimeSpan.FromSeconds(1), cancellationToken);
        clock.Advance(TimeSpan.FromSeconds(5));

        _ = await Assert.That(cache.ListExpired(clock.GetUtcNow().UtcDateTime, 10, static _ => true).Count).IsEqualTo(0);
    }

    /// <summary>
    /// Keys the caller keeps skipping, such as those of a group whose leader is away, cannot hold back a key it can expire: a call examines
    /// at most four due keys per key asked for, and a skipped key goes behind the keys due before that call.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task SkippedKeysDoNotStarveOthers(CancellationToken cancellationToken)
    {
        var (cache, clock) = Create(DeadlineAuthority.CommittedRecords);
        for (var i = 1; i <= 10; i++)
            Set(cache, "skipped" + i.ToString(CultureInfo.InvariantCulture), TimeSpan.FromSeconds(i), cancellationToken);

        Set(cache, "wanted", TimeSpan.FromSeconds(11), cancellationToken);
        clock.Advance(TimeSpan.FromSeconds(20));

        var calls = 0;
        IReadOnlyList<SlotKey> listed;
        do
        {
            clock.Advance(TimeSpan.FromSeconds(1));
            listed = cache.ListExpired(clock.GetUtcNow().UtcDateTime, 1, static key => string.Equals(key.Key, "wanted", StringComparison.Ordinal));
            calls++;
        }
        while (listed.Count == 0 && calls < 10);

        _ = await Assert.That(string.Join(',', Keys(listed))).IsEqualTo("wanted");
        _ = await Assert.That(calls).IsEqualTo(3);
    }

    private static (NodeCache<object?> Cache, FakeTimeProvider Clock) Create(DeadlineAuthority expiry)
    {
        var clock = new FakeTimeProvider(Start);
        return (new NodeCache<object?>(clock, new EntrySizeEstimator<object?>(), expiry: expiry), clock);
    }

    private static string[] Keys(IReadOnlyList<SlotKey> keys)
    {
        var names = new string[keys.Count];
        for (var i = 0; i < names.Length; i++)
            names[i] = keys[i].Key;

        return names;
    }

    private static void Set(NodeCache<object?> cache, string key, TimeSpan ttl, CancellationToken cancellationToken) => cache.Set(
        SlotKey.Default(key),
        new SlotEntry<object?>("v", 1, null, ttl),
        cancellationToken);
}
