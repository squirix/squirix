using System;
using System.Collections.Generic;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin;
using Squirix.Server.Core;
using Squirix.Server.TestKit.Logging;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.LocalCache;

/// <summary>Checks bounded, ordinal traversal of a dynamic cache namespace.</summary>
public sealed class OrderedScanTests
{
    /// <summary>The scan seeks past a nonresident key, crosses a batch boundary, and observes recovery and removal.</summary>
    /// <param name="keyed">Whether to split values over Acorin groups.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task SeeksWithinNamespaceAcrossBatches(bool keyed, CancellationToken token)
    {
        const string cacheName = "scan";
        using var payloads = keyed ? PayloadStore.Create(NullLogger<PayloadStore>.Instance) : null;
        var cache = new NodeCache<StoredValue>(TimeProvider.System, new CacheEntrySizeEstimator<StoredValue>(), (payloads, true));
        for (var number = 259; number >= 0; number--)
        {
            var key = string.Create(CultureInfo.InvariantCulture, $"k{number:D3}");
            cache.Set(new CacheKey(cacheName, key), new NodeCacheEntry<StoredValue>(StoredValue.FromText("value")), token);
        }

        cache.Set(new CacheKey("other", "k001"), new NodeCacheEntry<StoredValue>(StoredValue.FromText("other")), token);
        _ = cache.Remove(new CacheKey(cacheName, "k000"), token);
        _ = cache.Remove(new CacheKey(cacheName, "k012"), token);
        await cache.InsertRecoveryAsync(new CacheKey(cacheName, "k011a"), new NodeCacheEntry<StoredValue>(StoredValue.FromText("restored")), token);

        var keys = new List<CacheKey>();
        await foreach (var key in cache.Inventory.EnumerateScanKeysAsync(cacheName, "k000", token))
            keys.Add(key);

        _ = await Assert.That(keys.Count).IsEqualTo(259);
        _ = await Assert.That(keys[0]).IsEqualTo(new CacheKey(cacheName, "k001"));
        _ = await Assert.That(keys[11]).IsEqualTo(new CacheKey(cacheName, "k011a"));
        _ = await Assert.That(keys[12]).IsEqualTo(new CacheKey(cacheName, "k013"));
        _ = await Assert.That(keys[^1]).IsEqualTo(new CacheKey(cacheName, "k259"));
        for (var i = 1; i < keys.Count; i++)
            _ = await Assert.That(string.Equals(keys[i].Namespace, cacheName, StringComparison.Ordinal) && string.CompareOrdinal(keys[i - 1].Key, keys[i].Key) < 0).IsTrue();
    }
}
