using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Cache;
using Squirix.Server.Acorin.Disk;
using Squirix.Server.Acorin.Index;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.Logging;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Logging;
using Squirix.Transport.Wire.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Acorin;

/// <summary>Exercises the physical side of a one-entry grant below the configured cluster ceiling.</summary>
public sealed class RangeGrantInventoryTests
{
    /// <summary>Checks that incomplete index cannot prove empty interval.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task IncompleteIndexCannotProveEmptyInterval()
    {
        var index = new SlotStore<int>.KeyInventory();
        var position = RangeKeyInventory.Position.For(new SlotKey("cache", "acknowledged"));
        var hash = (ulong)position.Hash;
        var page = new SlotKey[1];
        _ = NodeExceptionAssert.For<InvalidOperationException>().Throws(
            (index, hash, position, page),
            static state => _ = state.index.CopyRangeKeys(1, state.hash, state.position.Hash + 1, null, state.page));
        index.Add(in position);
        _ = await Assert.That(index.CopyRangeKeys(1, hash, position.Hash + 1, null, page)).IsEqualTo(1);
        _ = await Assert.That(page[0]).IsEqualTo(position.Key);
        index.Remove(position.Key);
        _ = NodeExceptionAssert.For<InvalidOperationException>().Throws(
            (index, hash, position, page),
            static state => _ = state.index.CopyRangeKeys(1, state.hash, state.position.Hash + 1, null, state.page));
        _ = await Assert.That(index.CopyRangeKeys(0, hash, position.Hash + 1, null, page)).IsEqualTo(0);
    }

    /// <summary>Checks that replayed move keeps one victim and its original deadline.</summary>
    /// <param name="backed">Whether to use backing storage.</param>
    /// <param name="token">Cancels the scenario.</param>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ReplayPreservesVictimAndDeadline(bool backed, CancellationToken token)
    {
        using var storage = backed ? PayloadStore.Create(new DiagnosticSinkAdapter(NullLogger<PayloadStore>.Instance)) : null;
        var source = new EntryOrigin(Guid.NewGuid(), 7);
        var target = new EntryOrigin(Guid.NewGuid(), 11);
        var sourceId = source.Group.ToString("N");
        var targetId = target.Group.ToString("N");
        var cache = new NodeCache<SlotValue>(
            TimeProvider.System,
            null,
            (storage, true),
            new AdmissionBounds { Capacity = 8, Policy = ReplacementPolicy.Fifo },
            DeadlineAuthority.CommittedRecords,
            (_, _) => sourceId);
        var deadline = new DateTime(2001, 1, 1, 0, 0, 0, DateTimeKind.Utc);
        var first = new SlotKey("a", "moved🍒");
        var second = new SlotKey("b", first.Key);
        var incoming = new SlotKey(first.Namespace, "insert");
        var original = new SlotEntry<SlotValue>(SlotValue.FromText("value"), 3, deadline) { ReplicaOrigin = source };
        var moved = new SlotEntry<SlotValue>(original.Value, original.Version, original.ExpiresUtc)
        {
            ReplicaOrigin = target,
            InheritedVersion = new EntryInheritedVersion(source),
        };
        await cache.InsertRecoveryAsync(first, original, token);
        await cache.InsertRecoveryAsync(second, original, token);
        await cache.InsertRecoveryAsync(first, moved, token);
        await cache.InsertRecoveryAsync(first, moved, token);

        _ = await Assert.That(cache.SelectCapacityVictim(incoming)).IsNull();
        _ = await Assert.That(cache.InspectGrant(first, sourceId)).IsNull();
        _ = await Assert.That(cache.InspectGrant(first, targetId) is { Exists: true, Victim: null }).IsTrue();
        _ = await Assert.That(cache.InspectGrant(incoming, sourceId) is { Exists: false, Victim: null }).IsTrue();
        var decision = cache.InspectGrant(incoming, targetId);
        _ = await Assert.That(decision != null).IsTrue();
        _ = await Assert.That(decision.GetValueOrDefault().Exists).IsFalse();
        _ = await Assert.That(decision.GetValueOrDefault().Victim).IsEqualTo(first);
        var restored = cache.GetEntryRaw(first, token)!;
        _ = await Assert.That(restored.ReplicaOrigin).IsEqualTo(target);
        _ = await Assert.That(restored.InheritedVersion).IsEqualTo(moved.InheritedVersion);
        _ = await Assert.That(restored.ExpiresUtc).IsEqualTo(deadline);
        _ = await Assert.That(restored.Version).IsEqualTo(original.Version);
        await AssertCollisionAsync(cache, first, second, token);

        var replacement = new SlotEntry<SlotValue>(SlotValue.FromText("next")) { ReplicaOrigin = new EntryOrigin(target.Group, 12) };
        _ = await Assert.That(cache.Upsert(incoming, replacement, null, WriteKind.JournaledSet, token, decision.GetValueOrDefault().Victim)).IsTrue();
        _ = await Assert.That(cache.GetEntryRaw(first, token)).IsNull();
        _ = await Assert.That(cache.GetEntryRaw(second, token)!.ReplicaOrigin).IsEqualTo(source);
        _ = await Assert.That(cache.GetEntryRaw(incoming, token)!.ReplicaOrigin).IsEqualTo(replacement.ReplicaOrigin);
        _ = await Assert.That(cache.EntryCount).IsEqualTo(2);
        await AssertInventoryAsync(cache, token);
    }

    private static async Task AssertCollisionAsync(NodeCache<SlotValue> cache, SlotKey first, SlotKey second, CancellationToken token)
    {
        var hash = RangePartitioner.Hash(first.Key);
        var sameHash = new List<SlotKey>();
        await foreach (var key in cache.Inventory.EnumerateRangeKeysAsync(hash, (UInt128)hash + 1, true, token))
            sameHash.Add(key);
        _ = await Assert.That(sameHash.Count).IsEqualTo(2);
        _ = await Assert.That(sameHash[0]).IsEqualTo(first);
        _ = await Assert.That(sameHash[1]).IsEqualTo(second);
        await AssertInventoryAsync(cache, token);
    }

    private static async Task AssertInventoryAsync(NodeCache<SlotValue> cache, CancellationToken token)
    {
        var expected = new HashSet<SlotKey>();
        await foreach (var key in cache.EnumerateLiveKeysAsync(token, true))
            _ = await Assert.That(expected.Add(key)).IsTrue();
        _ = await Assert.That(expected.Count).IsEqualTo(cache.EntryCount);
        await foreach (var key in cache.Inventory.EnumerateRangeKeysAsync(0, (UInt128)1 << 64, true, token))
            _ = await Assert.That(expected.Remove(key)).IsTrue();
        _ = await Assert.That(expected.Count).IsEqualTo(0);
    }
}
