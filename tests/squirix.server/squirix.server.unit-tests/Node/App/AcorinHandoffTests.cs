using System;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Cache;
using Squirix.Server.Acorin.Disk;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.Core;
using Squirix.Server.Logging;
using Squirix.Server.Node.App;
using Squirix.Server.TestKit.Logging;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.App;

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
        using var storage = PayloadStore.Create(new DiagnosticSinkAdapter(NullLogger<PayloadStore>.Instance));
        var key = new CacheKey("handoff", "key");
        var probe = new CacheKey(key.Namespace, "probe");
        var group = source.Group.ToString("N");
        var groupMask = storage.BackingStore!.GroupCount - 1;
        var targetGroup = Guid.NewGuid();
        while ((HashCode.Combine(key.Namespace, group) & groupMask) == (HashCode.Combine(key.Namespace, targetGroup.ToString("N")) & groupMask))
            targetGroup = Guid.NewGuid();

        var target = new ReplicaEntryOrigin(targetGroup, 18);
        ICacheOwner<StoredValue> owner = new AcorinCacheAdapter<StoredValue>(
            new NodeCache<SlotValue>(
                TimeProvider.System,
                null,
                (storage, true),
                capacity ? new AdmissionBounds { Capacity = 1, Policy = ReplacementPolicy.Fifo } : null,
                groupForKey: (_, _) => group),
            TimeProvider.System,
            storage);
        var value = new NodeCacheEntry<StoredValue>(StoredValue.FromInteger(42), 11, DateTime.MaxValue).WithReplicaOrigin(in source);
        owner.Set(key, value, cancellationToken);

        if (capacity)
            _ = await Assert.That(owner.SelectCapacityVictim(probe).GetValueOrDefault()).IsEqualTo(key);

        var beforeActivation = owner.GetEntry(key, cancellationToken);
        _ = await Assert.That(beforeActivation!.ReplicaOrigin).IsEqualTo(source);
        var moved = beforeActivation.MoveToReplica(in target);
        owner.Set(key, moved, cancellationToken);

        // The target already holds the entry while the catalog still routes unrelated source keys to the old scope.
        _ = await Assert.That(owner.SelectCapacityVictim(probe)).IsNull();
        group = target.Group.ToString("N");
        if (capacity)
            _ = await Assert.That(owner.SelectCapacityVictim(probe).GetValueOrDefault()).IsEqualTo(key);

        var read = owner.GetEntry(key, cancellationToken);
        _ = await Assert.That(read!.Value.Integer).IsEqualTo(42L);
        _ = await Assert.That(read.ReplicaOrigin).IsEqualTo(target);
        _ = await Assert.That(read.InheritedVersion).IsEqualTo(moved.InheritedVersion);
        var utf8 = new Utf8CacheKey(Encoding.UTF8.GetBytes(key.Key), key.GetHashCode());
        var direct = owner.GetValueUtf8(key.Namespace, in utf8, cancellationToken);
        _ = await Assert.That(direct.Found).IsTrue();
        _ = await Assert.That(direct.Value.Integer).IsEqualTo(42L);
        await VerifySnapshotAsync(owner, key, moved, cancellationToken);

        if (capacity)
            await VerifyTargetEvictionAsync(owner, key, probe, targetGroup, cancellationToken);
    }

    private static async Task VerifySnapshotAsync(
        ICacheOwner<StoredValue> owner, CacheKey key, NodeCacheEntry<StoredValue> moved, CancellationToken cancellationToken)
    {
        var count = 0;
        await foreach (var (snapshotKey, entry) in owner.EnumerateLiveAsync(cancellationToken))
        {
            count++;
            _ = await Assert.That(snapshotKey).IsEqualTo(key);
            _ = await Assert.That(entry.Value.Integer).IsEqualTo(42L);
            _ = await Assert.That(entry.ReplicaOrigin).IsEqualTo(moved.ReplicaOrigin);
            _ = await Assert.That(entry.InheritedVersion).IsEqualTo(moved.InheritedVersion);
        }

        _ = await Assert.That(count).IsEqualTo(1);
    }

    private static async Task VerifyTargetEvictionAsync(
        ICacheOwner<StoredValue> owner, CacheKey key, CacheKey probe, Guid targetGroup, CancellationToken cancellationToken)
    {
        var next = new ReplicaEntryOrigin(targetGroup, 19);
        var replacement = new NodeCacheEntry<StoredValue>(StoredValue.FromInteger(43)).WithReplicaOrigin(in next);
        var victim = owner.SelectCapacityVictim(probe);
        _ = await Assert.That(owner.SetJournaled(probe, replacement, null, cancellationToken, victim)).IsTrue();
        _ = await Assert.That(owner.RawReader.GetEntryRaw(key, cancellationToken)).IsNull();
        _ = await Assert.That(owner.GetEntry(probe, cancellationToken)!.ReplicaOrigin).IsEqualTo(next);
        _ = await Assert.That(owner.EntryCount).IsEqualTo(1);
    }
}
