using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.Cluster;
using Squirix.Server.Core;
using Squirix.Server.Node.App;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Journaling;
using Squirix.Server.Storage.Replication;
using Squirix.Server.UnitTests.Support;
using Squirix.Testing;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using TUnit.Mocks;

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
            .WithReplicaOrigin(in prior).MoveToReplica(in origin);
        owner.Set(Key, entry, token);
        var neighbor = new CacheKey("cache", "neighbor");
        owner.Set(neighbor, entry.WithReplicaOrigin(in prior), token);
        clock.Advance(TimeSpan.FromMinutes(2));
        var prefix = Prefix();
        var metadata = prefix.Image.Pack();
        await using var frozen = new ReplicaGroupEntries.Frozen(entries);
        _ = await Assert.That(await frozen.CaptureAsync(prefix, metadata, token)).IsTrue();
        _ = await Assert.That(frozen.Matches(metadata)).IsTrue();
        _ = await Assert.That(frozen.Matches(prefix.Image.Pack())).IsFalse();
        owner.Set(Key, new NodeCacheEntry<StoredValue>(StoredValue.FromText("later")).WithReplicaOrigin(new ReplicaEntryOrigin(Group, 8)), token);
        var count = 0;
        await foreach (var item in frozen.ReadAsync(token))
        {
            count++;
            _ = await Assert.That(item.Key.Span.SequenceEqual("frozen"u8)).IsTrue();
            _ = await Assert.That(item.ExpiresUtcTicks).IsEqualTo(deadline.Ticks);
            _ = await Assert.That(JournalEntryPayload.TryDecodeWithDeadline<StoredValue>(item.Payload.Span, item.ExpiresUtcTicks, out var restored, out _)).IsTrue();
            _ = await Assert.That(restored!.Value.Memory.Span.SequenceEqual("first"u8)).IsTrue();
            _ = await Assert.That(restored.ReplicaOrigin).IsEqualTo(origin);
            _ = await Assert.That(restored.CurrentVersion).IsEqualTo(prior);
            _ = await Assert.That(restored.Version).IsEqualTo(11L);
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
        owner.Set(Key, new NodeCacheEntry<StoredValue>(StoredValue.FromText("x")).WithReplicaOrigin(in origin), token);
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

        _ = await Assert.That(CaptureCanceledAsync()).Throws<OperationCanceledException>();
        _ = await Assert.That(frozen.Matches(metadata)).IsFalse();
        return;

        async Task CaptureCanceledAsync()
        {
            _ = await frozen.CaptureAsync(prefix, metadata, new CancellationToken(true));
        }
    }

    /// <summary>A geometry barrier hides both keys from clients but a physical reseed must retain both.</summary>
    /// <param name="applied">Use the two children after applying the decision or the fenced parent.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task GeometryReseedPreservesBothSidesOfCut(bool applied, CancellationToken token)
    {
        var (owner, entries) = Create(new FakeTimeProvider(DateTimeOffset.UnixEpoch));
        var image = GeometryImage(applied);
        var metadata = image.Pack();
        var prefix = RangeServingPrefix.Recover(image.Cluster, Group.ToString("N"), 1, image.Applied, metadata);
        _ = await Assert.That(prefix.CanReconfigure(7, 1)).IsFalse();
        _ = await Assert.That(prefix.ForkReplay().Pins(7)).IsTrue();
        var origin = new ReplicaEntryOrigin(Group, 4);
        foreach (var key in new[] { "x{a}", "abc" })
        {
            owner.Set(new CacheKey("cache", key), new NodeCacheEntry<StoredValue>(StoredValue.FromText(key)).WithReplicaOrigin(in origin), token);
            _ = await Assert.That(prefix.Covers(image.Cluster, 7, 1, 2, "cache", key)).IsFalse();
            _ = await Assert.That(prefix.CoversPhysical(image.Cluster, 7, 1, 2, "cache", key)).IsTrue();
            _ = await Assert.That(prefix.CoversPhysical(image.Cluster, 7, 1, 2, "other", key)).IsFalse();
            _ = await Assert.That(prefix.CoversPhysical(image.Cluster, 6, 1, 2, "cache", key)).IsFalse();
        }

        await using var frozen = new ReplicaGroupEntries.Frozen(entries);
        _ = await Assert.That(await frozen.CaptureAsync(prefix, metadata, token)).IsTrue();
        var seen = 0;
        var count = 0;
        await foreach (var item in frozen.ReadAsync(token))
        {
            count++;
            if (item.Key.Span.SequenceEqual("x{a}"u8))
                seen |= 1;
            else if (item.Key.Span.SequenceEqual("abc"u8))
                seen |= 2;
            _ = await Assert.That(JournalEntryPayload.TryDecodeWithDeadline<StoredValue>(
                item.Payload.Span, item.ExpiresUtcTicks, out var restored, out _)).IsTrue();
            _ = await Assert.That(restored!.Value.Memory.Span.SequenceEqual(item.Key.Span)).IsTrue();
            _ = await Assert.That(restored.ReplicaOrigin).IsEqualTo(origin);
        }

        _ = await Assert.That(count).IsEqualTo(2);
        _ = await Assert.That(seen).IsEqualTo(3);
        _ = await Assert.That(prefix.Covers(image.Cluster, 7, 1, 2, "cache", "abc")).IsFalse();
    }

    /// <summary>The geometry exemption must not clear a live transfer pin in a disjoint range.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task TransferBlocksGeometryReseed(CancellationToken token)
    {
        var (_, entries) = Create(new FakeTimeProvider(DateTimeOffset.UnixEpoch));
        var image = GeometryImage(true);
        var neighbor = image.Owned[^1];
        var id = new RangeTransferIdentity(
            image.Cluster,
            Guid.NewGuid(),
            Guid.NewGuid(),
            neighbor,
            neighbor.Start,
            neighbor.End,
            Guid.NewGuid(),
            1,
            1,
            null,
            null);
        var freeze = new RangeTransferRecord(id, image.Applied, RangeTransferStep.Freeze, image.Applied, 0, ReplicaTargetStageDigest.Empty);
        image = image with { History = [.. image.History, freeze.Encode()] };
        var prefix = new RangeServingPrefix(image);
        _ = await Assert.That(prefix.CoversPhysical(image.Cluster, 7, 1, 2, "cache", "a")).IsFalse();
        _ = await Assert.That(prefix.ForkReplay().BlocksTransfer(7)).IsTrue();
        await using var frozen = new ReplicaGroupEntries.Frozen(entries);
        _ = await Assert.That(await frozen.CaptureAsync(prefix, image.Pack(), token)).IsFalse();
    }

    private static RangeGroupImage GeometryImage(bool applied)
    {
        var image = Prefix().Image;
        var parent = new RangeRoute(Guid.NewGuid(), 0, 1UL << 63, Group, 1);
        var lower = parent with { Id = Guid.NewGuid(), Epoch = 2, End = 1UL << 62 };
        var upper = parent with { Id = Guid.NewGuid(), Epoch = 2, Start = 1UL << 62 };
        var neighbor = new RangeRoute(Guid.NewGuid(), 1UL << 63, RangeBoundaryCodec.EndOfSpace, Group, 1);
        var change = new RangeChange(Guid.NewGuid(), Guid.NewGuid(), 1, 1, [parent], [lower, upper]);
        var fence = new RangeGeometryRecord(image.Cluster, change, 10, RangeGeometryStep.Fence, new HandoffLogPosition(5, 2), new HandoffLogPosition(5, 2));
        var apply = fence with { Step = RangeGeometryStep.Apply, Position = new HandoffLogPosition(6, 2), Decision = new HandoffLogPosition(11, 3) };
        return image with
        {
            Owned = applied ? [lower, upper, neighbor] : [parent, neighbor],
            Floors = applied ? [new RangeRejectionFloor(0, lower.End, -1), new RangeRejectionFloor(upper.Start, upper.End, -1), new RangeRejectionFloor(neighbor.Start, neighbor.End, -1)] : [new RangeRejectionFloor(0, parent.End, -1), new RangeRejectionFloor(neighbor.Start, neighbor.End, -1)],
            History = applied ? [fence.Encode(), apply.Encode()] : [fence.Encode()],
        };
    }

    private static (ICacheOwner<StoredValue> Owner, ReplicaGroupEntries Entries) Create(TimeProvider clock)
    {
        var cache = new NodeCache<SlotValue>(clock, null, (null, true), expiry: DeadlineAuthority.CommittedRecords);
        ICacheOwner<StoredValue> owner = new AcorinCacheAdapter<StoredValue>(cache, clock);
        var locator = INodeLocator.Mock(MockBehavior.Strict);
        return (owner, new ReplicaGroupEntries(owner, locator.Object, cache.RangeKeys(), owner.RawReader));
    }

    private static RangeServingPrefix Prefix()
    {
        var hash = RangePartitioner.Hash(Key.Key);
        var route = new RangeRoute(Guid.NewGuid(), hash, (UInt128)hash + 1, Group, 1);
        return new RangeServingPrefix(new RangeGroupImage(Guid.NewGuid(), Group, 1, new HandoffLogPosition(7, 2), [route], [new RangeRejectionFloor(hash, route.End, -1)], [], [])
        {
            Grants = [new RangeGrantState("cache", 1, 10, 5, 5, 1, [])],
        });
    }
}
