using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.Cluster;
using Squirix.Server.Core;
using Squirix.Server.Node.App;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Journaling;
using Squirix.Server.Storage.Replication;
using Squirix.Server.UnitTests.Support;
using Squirix.Testing;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using TUnit.Mocks;
using TUnit.Mocks.Generated;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Range repair exports a physical prefix under the commit gate, independent of the live locator and local time.</summary>
public sealed class RangePhysicalExportTests : ServerUnitTestBase
{
    private static readonly Guid Group = Guid.NewGuid();
    private static readonly CacheKey Key = new("cache", "frozen");

    /// <summary>Another write after capture cannot change the image or strip inherited CAS identity.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task ImmutableImagePreservesDeadlineAndOrigin(CancellationToken token)
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UnixEpoch);
        var (owner, entries) = Create(clock);
        var prior = new ReplicaEntryOrigin(Guid.NewGuid(), 50);
        var origin = new ReplicaEntryOrigin(Group, 7);
        var deadline = clock.GetUtcNow().UtcDateTime.AddMinutes(1);
        var entry = new NodeCacheEntry<StoredValue>(StoredValue.FromText("first"), 11, deadline)
            .WithReplicaOrigin(prior).MoveToReplica(in origin);
        owner.Set(Key, entry, token);
        var neighbor = new CacheKey("cache", "neighbor");
        owner.Set(neighbor, entry.WithReplicaOrigin(prior), token);
        clock.Advance(TimeSpan.FromMinutes(2));
        var prefix = Prefix();
        var metadata = prefix.Image.Pack();
        await using var frozen = new ReplicaGroupEntries.Frozen(entries);
        _ = await Assert.That(await frozen.CaptureAsync(prefix, metadata, token)).IsTrue();
        _ = await Assert.That(frozen.Matches(metadata)).IsTrue();
        _ = await Assert.That(frozen.Matches(prefix.Image.Pack())).IsFalse();
        owner.Set(Key, new NodeCacheEntry<StoredValue>(StoredValue.FromText("later")).WithReplicaOrigin(new(Group, 8)), token);
        var count = 0;
        await foreach (var item in frozen.ReadAsync(token))
        {
            count++;
            _ = await Assert.That(item.Key.Span.SequenceEqual("frozen"u8)).IsTrue();
            _ = await Assert.That(item.ExpiresUtcTicks).IsEqualTo(deadline.Ticks);
            _ = await Assert.That(JournalEntryPayload.TryDecodeWithDeadline<StoredValue>(item.Payload.Span, item.ExpiresUtcTicks, out var restored, out _)).IsTrue();
            _ = await Assert.That(restored!.Value.Memory.Span.SequenceEqual("first"u8)).IsTrue();
            _ = await Assert.That(restored!.ReplicaOrigin).IsEqualTo(origin);
            _ = await Assert.That(restored!.CurrentVersion).IsEqualTo(prior);
            _ = await Assert.That(restored!.Version).IsEqualTo(11L);
        }

        _ = await Assert.That(count).IsEqualTo(1);
    }

    /// <summary>An entry from a different owner or outside the applied prefix cannot be relabeled.</summary>
    /// <param name="foreign">Use the wrong group instead of an unapplied index.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task RejectsIncompatibleOrigin(bool foreign, CancellationToken token)
    {
        var (owner, entries) = Create(new FakeTimeProvider(DateTimeOffset.UnixEpoch));
        var origin = foreign ? new ReplicaEntryOrigin(Guid.NewGuid(), 1) : new ReplicaEntryOrigin(Group, 8);
        owner.Set(Key, new NodeCacheEntry<StoredValue>(StoredValue.FromText("x")).WithReplicaOrigin(origin), token);
        var prefix = Prefix();
        var metadata = prefix.Image.Pack();
        await using var frozen = new ReplicaGroupEntries.Frozen(entries);
        _ = await Assert.That(await frozen.CaptureAsync(prefix, metadata, token)).IsFalse();
        _ = await Assert.That(frozen.Matches(metadata)).IsFalse();
    }

    /// <summary>A cancelled capture never grants a stream ticket.</summary>
    [Test]
    public async Task CancellationLeavesNoReadableExport()
    {
        var (_, entries) = Create(new FakeTimeProvider(DateTimeOffset.UnixEpoch));
        var prefix = Prefix();
        var metadata = prefix.Image.Pack();
        await using var frozen = new ReplicaGroupEntries.Frozen(entries);
        _ = await Assert.That(async () =>
        {
            _ = await frozen.CaptureAsync(prefix, metadata, new CancellationToken(true));
        }).Throws<OperationCanceledException>();
        _ = await Assert.That(frozen.Matches(metadata)).IsFalse();
    }

    private static (ICacheOwner<StoredValue> Owner, ReplicaGroupEntries Entries) Create(TimeProvider clock)
    {
        var cache = new NodeCache<SlotValue>(clock, null, (null, true), expiry: DeadlineAuthority.CommittedRecords);
        ICacheOwner<StoredValue> owner = new AcorinCacheAdapter<StoredValue>(cache, clock);
        var locator = INodeLocator.Mock(MockBehavior.Strict);
        return (owner, new ReplicaGroupEntries(owner, locator.Object, cache.Inventory, owner.RawReader));
    }

    private static RangeServingPrefix Prefix()
    {
        var hash = RangePartitioner.Hash(Key.Key);
        var route = new RangeRoute(Guid.NewGuid(), hash, (UInt128)hash + 1, Group, 1);
        return new RangeServingPrefix(new RangeGroupImage(Guid.NewGuid(), Group, 1, new(7, 2), [route], [new(hash, route.End, -1)], [], [])
        {
            Grants = [new("cache", 1, 10, 5, 5, 1, [])],
        });
    }
}
