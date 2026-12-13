using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Core;
using Squirix.Server.LocalCache;
using Squirix.Server.LocalCache.Acorin;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.LocalCache;

/// <summary>Verifies that the Acorin cache preserves entry metadata during a handoff.</summary>
public sealed class AcorinHandoffTests
{
    /// <summary>A handoff keeps replica metadata and Acorin values visible through a policy owner change.</summary>
    /// <param name="capacity">Whether capacity eviction is enabled.</param>
    /// <param name="cancellationToken">Test cancellation.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task HandoffPreservesValueAndReplicaVersion(bool capacity, CancellationToken cancellationToken)
    {
        var source = new ReplicaEntryOrigin(Guid.NewGuid(), 11);
        using var storage = PayloadStore.Create();
        var key = new CacheKey("handoff", "key");
        var probe = new CacheKey(key.Namespace, "probe");
        var group = source.Group.ToString("N");
        var groupMask = storage.BackingStore!.GroupCount - 1;
        var targetGroup = Guid.NewGuid();
        while ((HashCode.Combine(key.Namespace, group) & groupMask) == (HashCode.Combine(key.Namespace, targetGroup.ToString("N")) & groupMask))
            targetGroup = Guid.NewGuid();

        var target = new ReplicaEntryOrigin(targetGroup, 18);
        var cache = new NodeCache<StoredValue>(
            TimeProvider.System, null, (storage, true), capacity ? new EvictionOptions { Capacity = 1, Policy = EvictionPolicyType.Fifo } : null, groupForKey: _ => group);
        var value = new NodeCacheEntry<StoredValue>(StoredValue.FromInteger(42), 11, DateTime.MaxValue).WithReplicaOrigin(in source);
        cache.Set(key, value, cancellationToken);

        if (capacity)
            _ = await Assert.That(cache.SelectCapacityVictim(probe).GetValueOrDefault()).IsEqualTo(key);

        var beforeActivation = cache.GetEntry(key, cancellationToken);
        _ = await Assert.That(beforeActivation!.ReplicaOrigin).IsEqualTo(source);
        var moved = beforeActivation.MoveToReplica(in target);
        cache.Set(key, moved, cancellationToken);

        // The target already holds the entry while the catalog still routes unrelated source keys to the old scope.
        _ = await Assert.That(cache.SelectCapacityVictim(probe)).IsNull();
        group = target.Group.ToString("N");
        if (capacity)
            _ = await Assert.That(cache.SelectCapacityVictim(probe).GetValueOrDefault()).IsEqualTo(key);

        var read = cache.GetEntry(key, cancellationToken);
        _ = await Assert.That(read!.Value.Integer).IsEqualTo(42L);
        _ = await Assert.That(read.ReplicaOrigin).IsEqualTo(target);
        _ = await Assert.That(read.InheritedVersion).IsEqualTo(moved.InheritedVersion);
        var count = 0;
        await foreach (var (snapshotKey, entry) in cache.EnumerateLiveAsync(cancellationToken))
        {
            count++;
            _ = await Assert.That(snapshotKey).IsEqualTo(key);
            _ = await Assert.That(entry.Value.Integer).IsEqualTo(42L);
            _ = await Assert.That(entry.ReplicaOrigin).IsEqualTo(target);
            _ = await Assert.That(entry.InheritedVersion).IsEqualTo(moved.InheritedVersion);
        }

        _ = await Assert.That(count).IsEqualTo(1);
    }
}
