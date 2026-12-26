using System;
using System.Collections.Generic;
using System.Globalization;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Cache;
using Squirix.Server.Acorin.Disk;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.Logging;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Logging;
using Squirix.Transport.Wire.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Acorin;

/// <summary>Exercises range traversal through the physical cache APIs.</summary>
public sealed class RangeTraversalTests
{
    /// <summary>Invalid writes and replay cannot displace an acknowledged key or enter either index.</summary>
    /// <param name="backed">Whether to store values through the keyed index.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task RejectionPreservesCapacityAndInventory(bool backed, CancellationToken token)
    {
        using var payloads = backed ? PayloadStore.Create(new DiagnosticSinkAdapter(NullLogger<PayloadStore>.Instance)) : null;
        var cache = new NodeCache<SlotValue>(
            TimeProvider.System,
            null,
            (payloads, true),
            new AdmissionBounds { Capacity = 1, Policy = ReplacementPolicy.Fifo });
        var kept = SlotKey.Default("existing");
        var entry = new SlotEntry<SlotValue>(SlotValue.FromText("value"));
        cache.Set(kept, entry, token);
        var invalid = SlotKey.Default("invalid\u0001");
        _ = NodeExceptionAssert.For<ArgumentException>().Throws((cache, invalid, entry, token), static state => state.cache.Set(state.invalid, state.entry, state.token));
        _ = await NodeAsyncAssert.ThrowsAsync<ArgumentException>(RecoverAsync(), TimeSpan.FromSeconds(5), TimeProvider.System, token);
        _ = await Assert.That(cache.EntryCount).IsEqualTo(1);
        _ = await Assert.That(cache.GetValue(kept, token).Found).IsTrue();
        _ = await Assert.That(cache.SelectCapacityVictim(invalid)).IsEqualTo(kept);
        var inventory = await ReadAsync(cache.Inventory, token);
        _ = await Assert.That(inventory.Count).IsEqualTo(1);
        _ = await Assert.That(inventory[0]).IsEqualTo(kept);
        return;

        async Task RecoverAsync()
        {
            await cache.InsertRecoveryAsync(invalid, entry, token);
        }
    }

    /// <summary>Moving a co-located entry preserves direct reads and exactly one capacity charge.</summary>
    /// <param name="backed">Whether to store values through the keyed index.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ActivationPreservesPhysicalPlacement(bool backed, CancellationToken token)
    {
        using var payloads = backed ? PayloadStore.Create(new DiagnosticSinkAdapter(NullLogger<PayloadStore>.Instance)) : null;
        var source = new EntryOrigin(Guid.NewGuid(), 1);
        var target = new EntryOrigin(Guid.NewGuid(), 2);
        var key = SlotKey.Default("moved🍒");
        var next = SlotKey.Default("next");
        var cache = new NodeCache<SlotValue>(
            TimeProvider.System,
            null,
            (payloads, true),
            new AdmissionBounds { Capacity = 1, Policy = ReplacementPolicy.Fifo },
            DeadlineAuthority.CommittedRecords,
            (_, name) => (string.Equals(name, next.Key, StringComparison.Ordinal) ? target : source).Group.ToString("N"));
        var entry = new SlotEntry<SlotValue>(SlotValue.FromText("value")) { ReplicaOrigin = source };
        cache.Set(key, entry, token);
        var moved = new SlotEntry<SlotValue>(entry.Value, entry.Version, entry.ExpiresUtc, entry.Expiration, entry.Tags)
        {
            ReplicaOrigin = target,
            InheritedVersion = new EntryInheritedVersion(source),
        };
        cache.Set(key, moved, token);
        cache.Set(key, moved, token);
        var utf8 = new SlotUtf8Key(Encoding.UTF8.GetBytes(key.Key), key.GetHashCode());
        var read = cache.GetValueUtf8(key.Namespace, in utf8, token);
        _ = await Assert.That(read.Found).IsTrue();
        _ = await Assert.That(Encoding.UTF8.GetString(read.Value.Memory.Span)).IsEqualTo("value");
        _ = await Assert.That(cache.SelectCapacityVictim(key)).IsNull();
        _ = await Assert.That(cache.SelectCapacityVictim(next)).IsEqualTo(key);
        var inventory = await ReadAsync(cache.Inventory, token);
        _ = await Assert.That(inventory.Count).IsEqualTo(1);
        _ = await Assert.That(inventory[0]).IsEqualTo(key);
    }

    /// <summary>Checks bounded pages across table growth and removal during traversal.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task PagesResumePastRemovedCursor(CancellationToken token)
    {
        var cache = new NodeCache<SlotValue>(TimeProvider.System, null, (null, true));
        var entry = new SlotEntry<SlotValue>(SlotValue.FromText("value"));
        var keys = new List<SlotKey>();
        for (var i = 0; i < 521; i++)
        {
            var key = SlotKey.Default(i.ToString(CultureInfo.InvariantCulture));
            keys.Add(key);
            cache.Set(key, entry, token);
        }

        keys.Sort(static (a, b) => RangePartitioner.Hash(a.Key).CompareTo(RangePartitioner.Hash(b.Key)));
        var position = 0;
        await foreach (var key in cache.Inventory.EnumerateRangeKeysAsync(0, (UInt128)1 << 64, true, token))
        {
            _ = await Assert.That(key).IsEqualTo(keys[position++]);
            if (position == 256)
                _ = await Assert.That(cache.Remove(key, token)).IsTrue();
        }

        _ = await Assert.That(position).IsEqualTo(keys.Count);
        _ = await Assert.That(cache.EntryCount).IsEqualTo(520);
    }

    private static async Task<List<SlotKey>> ReadAsync(NodeCache<SlotValue>.InventoryTraversal inventory, CancellationToken token)
    {
        var keys = new List<SlotKey>();
        await foreach (var key in inventory.EnumerateRangeKeysAsync(0, (UInt128)1 << 64, true, token))
            keys.Add(key);

        return keys;
    }
}
