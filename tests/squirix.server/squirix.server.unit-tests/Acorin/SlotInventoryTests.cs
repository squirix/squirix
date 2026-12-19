using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Cache;
using Squirix.Server.Acorin.Disk;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.Logging;
using Squirix.Server.TestKit.Logging;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Acorin;

/// <summary>Checks that the Acorin slot inventory follows the resident entries.</summary>
public sealed class SlotInventoryTests
{
    /// <summary>A slot lookup sees inserts and drops keys that were evicted or removed.</summary>
    /// <param name="keyed">Whether to use Acorin-backed values.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task TracksInsertionEvictionAndRemoval(bool keyed, CancellationToken token)
    {
        using var payloads = keyed ? PayloadStore.Create(new DiagnosticSinkAdapter(NullLogger<PayloadStore>.Instance)) : null;
        var eviction = new AdmissionBounds { Capacity = 2, Policy = ReplacementPolicy.Fifo };
        var cache = new NodeCache<SlotValue>(TimeProvider.System, new EntrySizeEstimator<SlotValue>(), (payloads, true), eviction);
        var first = new SlotKey("cache", "{moving}first");
        var second = new SlotKey("cache", "{moving}second");
        var unrelated = new SlotKey("cache", "{stationary}other");
        var slot = RedisHashSlot.GetSlot(first.Key);
        var entry = new SlotEntry<SlotValue>(SlotValue.FromText("value"));
        cache.Set(first, entry, token);
        cache.Set(unrelated, entry, token);

        var keys = await ReadSlotAsync(cache.Inventory, slot, token);
        _ = await Assert.That(keys.Count).IsEqualTo(1);
        _ = await Assert.That(keys[0]).IsEqualTo(first);

        cache.Set(second, entry, token);
        keys = await ReadSlotAsync(cache.Inventory, slot, token);
        _ = await Assert.That(keys.Count).IsEqualTo(1);
        _ = await Assert.That(keys[0]).IsEqualTo(second);

        _ = cache.Remove(second, token);
        _ = await Assert.That(await ReadSlotAsync(cache.Inventory, slot, token)).IsEmpty();
    }

    private static async Task<List<SlotKey>> ReadSlotAsync(NodeCache<SlotValue>.InventoryTraversal inventory, int slot, CancellationToken token)
    {
        var keys = new List<SlotKey>();
        await foreach (var (key, _) in inventory.EnumerateSlotAsync(slot, token))
            keys.Add(key);

        return keys;
    }
}
