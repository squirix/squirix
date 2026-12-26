using System;
using System.Buffers.Binary;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.Core;
using Squirix.Server.Node.App;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit.IO;
using Squirix.Server.UnitTests.Support;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.UnitTests.Node.Services.ReplicaOwnerTestKit;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Speculation uses a stable source generation, not the identity of the Acorin adapter's wrapper.</summary>
public sealed class RangePrecopyAdapterTests
{
    /// <summary>Inline floating-point representations must be bit-exact and oversized speculative values must fall back.</summary>
    [Test]
    public async Task EvidenceIncludesKindAndBits()
    {
        var source = Guid.NewGuid();
        var parent = new RangeRoute(Guid.NewGuid(), 0, RangeBoundaryCodec.EndOfSpace, source, 1);
        var id = new RangeTransferIdentity(Guid.NewGuid(), Guid.NewGuid(), Guid.NewGuid(), parent, 0, parent.End, Guid.NewGuid(), 1, 1, null, null);
        var candidate = new RangePrecopy(id, new HandoffLogPosition(5, 1));
        var key = new CacheKey("cache", "scalar");
        _ = await Assert.That(candidate.TryAdd(key, Entry(StoredValue.FromDouble(-0.0)))).IsTrue();
        _ = await Assert.That(candidate.Find(key, Entry(StoredValue.FromDouble(-0.0)))).IsNotNull();
        _ = await Assert.That(candidate.Find(key, Entry(StoredValue.FromDouble(0.0)))).IsNull();
        _ = await Assert.That(candidate.Find(key, Entry(StoredValue.FromInteger(long.MinValue)))).IsNull();
        var large = Entry(StoredValue.FromBinary(new byte[HandoffPrecopy.MaximumBytes]));
        _ = await Assert.That(candidate.TryAdd(new CacheKey("cache", "large"), large)).IsFalse();
        return;

        NodeCacheEntry<StoredValue> Entry(StoredValue value)
        {
            return new NodeCacheEntry<StoredValue>(value).WithReplicaOrigin(new ReplicaEntryOrigin(source, 5));
        }
    }

    /// <summary>A recreated wrapper may match an unchanged physical entry. Every different provenance or value must fall back.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task ReusesOnlyExactAcorinGeneration(CancellationToken token)
    {
        using var root = new TempDirectory("range-precopy");
        await using var journal = await StallableJournal.CreateAsync(root, false, token);
        var harness = new FusedWriteHarness(root, journal);
        var inventory = new NodeCache<SlotValue>(harness.Clock, null, (null, true));
        var payload = new RangeTransferPayload(inventory.RangeKeys(), harness.Physical.RawReader, harness.Cache);
        var source = Guid.NewGuid();
        var parent = new RangeRoute(Guid.NewGuid(), 0, RangeBoundaryCodec.EndOfSpace, source, 1);
        var id = new RangeTransferIdentity(Guid.NewGuid(), Guid.NewGuid(), Guid.NewGuid(), parent, 0, parent.End, Guid.NewGuid(), 1, 1, null, null);
        var key = new CacheKey("cache", "key");
        var slot = new SlotKey(key.Namespace, key.Key);
        inventory.Set(slot, new SlotEntry<SlotValue>(SlotValue.FromText("index")), token);
        var deadline = harness.Clock.GetUtcNow().UtcDateTime.AddHours(1);
        var origin = new ReplicaEntryOrigin(source, 5);
        var prior = new ReplicaEntryOrigin(Guid.NewGuid(), 10);
        var original = new NodeCacheEntry<StoredValue>(StoredValue.FromText("kept"), 11, deadline)
            .WithReplicaOrigin(in prior).MoveToReplica(in origin);
        await harness.Cache.SetEntryAsync(NewOperationId(), key, original, null, (true, null), token);
        var copy = await Assert.That(await payload.PrepareAsync(id, new HandoffLogPosition(5, 1), token)).IsNotNull();
        var first = await Assert.That(harness.Physical.RawReader.GetEntryRaw(key, token)).IsNotNull();
        var second = await Assert.That(harness.Physical.RawReader.GetEntryRaw(key, token)).IsNotNull();
        _ = await Assert.That(ReferenceEquals(first, second)).IsFalse();
        var frame = await Assert.That(copy.Find(key, second)).IsNotNull();
        var payloadBytes = frame.AsMemory(sizeof(int));
        _ = await Assert.That(BinaryPrimitives.ReadInt32LittleEndian(frame)).IsEqualTo(payloadBytes.Length);
        var stored = await Assert.That(ReplicaHandoffImageCodec.Decode(payloadBytes).Entry).IsNotNull();
        _ = await Assert.That(stored.Payload.Span.SequenceEqual(ReplicaCacheApplier.EncodeEntry(second))).IsTrue();
        _ = await Assert.That(stored.ExpiresUtcTicks).IsEqualTo(deadline.Ticks);
        _ = await Assert.That(copy.Find(key with { Namespace = "other" }, second)).IsNull();
        _ = await Assert.That(copy.Find(key, second.WithReplicaOrigin(in origin))).IsNull();
        _ = await Assert.That(copy.Find(key, Changed("lost", 11, deadline, origin))).IsNull();
        _ = await Assert.That(copy.Find(key, Changed("kept", 12, deadline, origin))).IsNull();
        _ = await Assert.That(copy.Find(key, Changed("kept", 11, deadline.AddTicks(1), origin))).IsNull();
        _ = await Assert.That(copy.Find(key, Changed("kept", 11, deadline, new ReplicaEntryOrigin(source, 4)))).IsNull();
        _ = await Assert.That(copy.Find(key, Changed("kept", 11, deadline, new ReplicaEntryOrigin(Guid.NewGuid(), 5)))).IsNull();
        _ = await Assert.That(copy.Find(key, Changed("kept", 11, deadline, new ReplicaEntryOrigin(source, 6)))).IsNull();
        return;

        NodeCacheEntry<StoredValue> Changed(string text, int version, DateTime expiry, ReplicaEntryOrigin current)
        {
            return new NodeCacheEntry<StoredValue>(StoredValue.FromText(text), version, expiry).WithReplicaOrigin(in prior).MoveToReplica(in current);
        }
    }
}
