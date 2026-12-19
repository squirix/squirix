using System;
using System.Collections.Generic;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Cache;
using Squirix.Server.Acorin.Disk;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.Logging;
using Squirix.Server.TestKit.Logging;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Acorin;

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
        using var payloads = keyed ? PayloadStore.Create(new DiagnosticSinkAdapter(NullLogger<PayloadStore>.Instance)) : null;
        var cache = new NodeCache<SlotValue>(TimeProvider.System, new EntrySizeEstimator<SlotValue>(), (payloads, true));
        for (var number = 259; number >= 0; number--)
        {
            var key = string.Create(CultureInfo.InvariantCulture, $"k{number:D3}");
            cache.Set(new SlotKey(cacheName, key), new SlotEntry<SlotValue>(SlotValue.FromText("value")), token);
        }

        cache.Set(new SlotKey("other", "k001"), new SlotEntry<SlotValue>(SlotValue.FromText("other")), token);
        _ = cache.Remove(new SlotKey(cacheName, "k000"), token);
        _ = cache.Remove(new SlotKey(cacheName, "k012"), token);
        await cache.InsertRecoveryAsync(new SlotKey(cacheName, "k011a"), new SlotEntry<SlotValue>(SlotValue.FromText("restored")), token);

        var keys = new List<string>();
        await foreach (var key in cache.Inventory.EnumerateScanKeysAsync(cacheName, "k000", token))
            keys.Add(key);

        _ = await Assert.That(keys.Count).IsEqualTo(259);
        _ = await Assert.That(keys[0]).IsEqualTo("k001");
        _ = await Assert.That(keys[11]).IsEqualTo("k011a");
        _ = await Assert.That(keys[12]).IsEqualTo("k013");
        _ = await Assert.That(keys[^1]).IsEqualTo("k259");
        for (var i = 1; i < keys.Count; i++)
            _ = await Assert.That(string.CompareOrdinal(keys[i - 1], keys[i]) < 0).IsTrue();
    }
}
