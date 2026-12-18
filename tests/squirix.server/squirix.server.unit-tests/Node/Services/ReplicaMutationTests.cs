using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Core;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using TUnit.Mocks;
using TUnit.Mocks.Arguments;
using TUnit.Mocks.Generated;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Replicated mutation prepare/apply round-trips over an in-memory cache.</summary>
public sealed class ReplicaMutationTests : ServerUnitTestBase
{
    /// <summary>A second try-add for the same key reports false with a matching outcome.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task AddDuplicateFails(CancellationToken cancellationToken)
    {
        var cache = new MemoryCache();
        var factory = new ReplicaMutationFactory(cache, "g1", 1UL, TimeProvider.System, NullLogger.Instance);

        var first = await factory.PrepareTryAddAsync("op-1", "cache", "k", new NodeCacheEntry<StoredValue> { Value = StoredValue.FromText("v1") }, 1UL, cancellationToken);
        await ReplicaCacheApplier.ApplyAsync(cache, await DecodeRecordAsync(first), cancellationToken);
        _ = await Assert.That(ReplicaOutcomeCodec.TryDecode(first.OutcomePayload, out var firstApplied, out _)).IsTrue();
        _ = await Assert.That(firstApplied).IsTrue();

        var second = await factory.PrepareTryAddAsync("op-2", "cache", "k", new NodeCacheEntry<StoredValue> { Value = StoredValue.FromText("v2") }, 2UL, cancellationToken);
        await ReplicaCacheApplier.ApplyAsync(cache, await DecodeRecordAsync(second), cancellationToken);
        _ = await Assert.That(ReplicaOutcomeCodec.TryDecode(second.OutcomePayload, out var secondApplied, out _)).IsTrue();
        _ = await Assert.That(secondApplied).IsFalse();
    }

    /// <summary>A preparing that faults while reading the local entry propagates the fault, so the reserved log index is left unconsumed for a retry.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task FailedPreparePropagatesFault(CancellationToken cancellationToken)
    {
        var fault = new InvalidOperationException("local read failed");
        var faulting = IRequestCache<StoredValue>.Mock(MockBehavior.Strict);
        _ = faulting.GetEntryAsync(Arg.Any<CacheKey>(), Arg.Any<CancellationToken>(), Arg.Any<ICacheRequestContext?>())
                    .ReturnsAsync(ValueTask.FromException<NodeCacheEntry<StoredValue>?>(fault));
        var factory = new ReplicaMutationFactory(faulting.Object, "g1", 1UL, TimeProvider.System, NullLogger.Instance);

        var thrown = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException>(
            factory.PrepareRemoveAsync("op-1", "cache", "k", 42UL, cancellationToken).AsTask(),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);

        _ = await Assert.That(thrown).IsSameReferenceAs(fault);
    }

    /// <summary>Outcome bytes encode only the applied flag.</summary>
    [Test]
    public async Task OutcomeCodecRoundTrips()
    {
        _ = await Assert.That(ReplicaOutcomeCodec.DecodeApplied(ReplicaOutcomeCodec.Applied)).IsTrue();
        _ = await Assert.That(ReplicaOutcomeCodec.DecodeApplied(ReplicaOutcomeCodec.NotApplied)).IsFalse();
        _ = await Assert.That(ReplicaOutcomeCodec.TryDecode(new byte[] { 1, 2 }, out _, out _)).IsFalse();
        _ = await Assert.That(ReplicaOutcomeCodec.TryDecode(new byte[] { 1, 9, 0, 0, 0 }, out _, out _)).IsFalse();
    }

    /// <summary>Expiration removal reports whether an expiration was present.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task RemoveExpirationReportsPresence(CancellationToken cancellationToken)
    {
        var cache = new MemoryCache();
        var factory = new ReplicaMutationFactory(cache, "g1", 1UL, TimeProvider.System, NullLogger.Instance);
        var plain = factory.PrepareSet("op-1", "cache", "k", new NodeCacheEntry<StoredValue> { Value = StoredValue.FromText("v1") }, 1UL);
        await ReplicaCacheApplier.ApplyAsync(cache, await DecodeRecordAsync(plain), cancellationToken);

        var absent = await factory.PrepareRemoveExpirationAsync("op-2", "cache", "k", 2UL, cancellationToken);
        await ReplicaCacheApplier.ApplyAsync(cache, await DecodeRecordAsync(absent), cancellationToken);
        _ = await Assert.That(ReplicaOutcomeCodec.DecodeApplied(absent.OutcomePayload)).IsFalse();

        var timed = factory.PrepareSet(
            "op-3",
            "cache",
            "timed",
            new NodeCacheEntry<StoredValue> { Value = StoredValue.FromText("v1"), ExpiresUtc = DateTime.UtcNow.AddHours(1) },
            3UL);
        await ReplicaCacheApplier.ApplyAsync(cache, await DecodeRecordAsync(timed), cancellationToken);

        var present = await factory.PrepareRemoveExpirationAsync("op-4", "cache", "timed", 4UL, cancellationToken);
        await ReplicaCacheApplier.ApplyAsync(cache, await DecodeRecordAsync(present), cancellationToken);
        _ = await Assert.That(ReplicaOutcomeCodec.DecodeApplied(present.OutcomePayload)).IsTrue();
    }

    /// <summary>Expiration removal is a client mutation: it is scoped to its cache and recorded as a user mutation, not as a tombstone.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task RemoveExpirationIsUserMutation(CancellationToken cancellationToken)
    {
        var factory = new ReplicaMutationFactory(new MemoryCache(), "g1", 1UL, TimeProvider.System, NullLogger.Instance);

        var prepared = await factory.PrepareRemoveExpirationAsync("op-1", "cache", "k", 1UL, cancellationToken);
        var record = await DecodeRecordAsync(prepared);

        _ = await Assert.That(prepared.OperationScope).IsEqualTo("cache");
        _ = await Assert.That(record.OperationScope).IsEqualTo("cache");
        _ = await Assert.That(record.RecordKind).IsEqualTo("user-mutation");
    }

    /// <summary>Remove records only whether a live entry was removed, then reports missing.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task RemoveReturnsBoolean(CancellationToken cancellationToken)
    {
        var cache = new MemoryCache();
        var factory = new ReplicaMutationFactory(cache, "g1", 1UL, TimeProvider.System, NullLogger.Instance);
        var prepared = factory.PrepareSet("op-1", "cache", "k", new NodeCacheEntry<StoredValue> { Value = StoredValue.FromText("v1") }, 1UL);
        await ReplicaCacheApplier.ApplyAsync(cache, await DecodeRecordAsync(prepared), cancellationToken);

        var mutation = await factory.PrepareRemoveAsync("op-2", "cache", "k", 2UL, cancellationToken);
        await ReplicaCacheApplier.ApplyAsync(cache, await DecodeRecordAsync(mutation), cancellationToken);
        _ = await Assert.That(ReplicaOutcomeCodec.TryDecode(mutation.OutcomePayload, out var removed, out var previous)).IsTrue();
        _ = await Assert.That(removed).IsTrue();
        _ = await Assert.That(previous.IsEmpty).IsTrue();

        var missing = await factory.PrepareRemoveAsync("op-3", "cache", "k", 3UL, cancellationToken);
        await ReplicaCacheApplier.ApplyAsync(cache, await DecodeRecordAsync(missing), cancellationToken);
        _ = await Assert.That(ReplicaOutcomeCodec.DecodeApplied(missing.OutcomePayload)).IsFalse();
        _ = await Assert.That(ReplicaOutcomeCodec.TryDecode(missing.OutcomePayload, out var removedAgain, out _)).IsTrue();
        _ = await Assert.That(removedAgain).IsFalse();
    }

    /// <summary>A prepared set applies and reads back through the record.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task SetAppliesThroughRecord(CancellationToken cancellationToken)
    {
        var cache = new MemoryCache();
        var factory = new ReplicaMutationFactory(cache, "g1", 1UL, TimeProvider.System, NullLogger.Instance);
        var entry = new NodeCacheEntry<StoredValue> { Value = StoredValue.FromText("v1") };

        var mutation = factory.PrepareSet("op-1", "cache", "k", entry, 1UL);
        var record = await DecodeRecordAsync(mutation);

        await ReplicaCacheApplier.ApplyAsync(cache, in record, cancellationToken);
        var read = await cache.GetValueAsync(new CacheKey("cache", "k"), cancellationToken);
        _ = await Assert.That(read.Found).IsTrue();
        var firstValue = StoredValueProbe.Text(read.Value);
        _ = await Assert.That(firstValue).IsEqualTo("v1");
    }

    /// <summary>Touch succeeds only for present keys.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task TouchRequiresPresentKey(CancellationToken cancellationToken)
    {
        var cache = new MemoryCache();
        var factory = new ReplicaMutationFactory(cache, "g1", 1UL, TimeProvider.System, NullLogger.Instance);

        var missing = await factory.PrepareTouchAsync("op-1", "cache", "k", TimeSpan.FromMinutes(5), 1UL, cancellationToken);
        await ReplicaCacheApplier.ApplyAsync(cache, await DecodeRecordAsync(missing), cancellationToken);
        _ = await Assert.That(ReplicaOutcomeCodec.DecodeApplied(missing.OutcomePayload)).IsFalse();

        var prepared = factory.PrepareSet("op-2", "cache", "k", new NodeCacheEntry<StoredValue> { Value = StoredValue.FromText("v1") }, 2UL);
        await ReplicaCacheApplier.ApplyAsync(cache, await DecodeRecordAsync(prepared), cancellationToken);

        var touch = await factory.PrepareTouchAsync("op-3", "cache", "k", TimeSpan.FromMinutes(5), 3UL, cancellationToken);
        await ReplicaCacheApplier.ApplyAsync(cache, await DecodeRecordAsync(touch), cancellationToken);
        _ = await Assert.That(ReplicaOutcomeCodec.DecodeApplied(touch.OutcomePayload)).IsTrue();
    }

    /// <summary>Update replaces the value of a present key only.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task UpdateRequiresPresentKey(CancellationToken cancellationToken)
    {
        var cache = new MemoryCache();
        var factory = new ReplicaMutationFactory(cache, "g1", 1UL, TimeProvider.System, NullLogger.Instance);

        var missing = await factory.PrepareUpdateAsync("op-1", "cache", "k", StoredValue.FromText("v9"), 1UL, cancellationToken);
        await ReplicaCacheApplier.ApplyAsync(cache, await DecodeRecordAsync(missing), cancellationToken);
        _ = await Assert.That(ReplicaOutcomeCodec.DecodeApplied(missing.OutcomePayload)).IsFalse();

        var prepared = factory.PrepareSet("op-2", "cache", "k", new NodeCacheEntry<StoredValue> { Value = StoredValue.FromText("v1") }, 2UL);
        await ReplicaCacheApplier.ApplyAsync(cache, await DecodeRecordAsync(prepared), cancellationToken);

        var update = await factory.PrepareUpdateAsync("op-3", "cache", "k", StoredValue.FromText("v2"), 3UL, cancellationToken);
        await ReplicaCacheApplier.ApplyAsync(cache, await DecodeRecordAsync(update), cancellationToken);
        _ = await Assert.That(ReplicaOutcomeCodec.DecodeApplied(update.OutcomePayload)).IsTrue();
        var read = await cache.GetValueAsync(new CacheKey("cache", "k"), cancellationToken);
        _ = await Assert.That(read.Found).IsTrue();
        var secondValue = StoredValueProbe.Text(read.Value);
        _ = await Assert.That(secondValue).IsEqualTo("v2");
    }

    private static async Task<ReplicaLogRecord> DecodeRecordAsync(PreparedReplicaMutation mutation)
    {
        var decoded = ReplicaLogCodec.DecodeBorrowed(mutation.CanonicalPayload);
        _ = await Assert.That(decoded).IsNotNull();
        return decoded.Value;
    }

    /// <summary>In-memory logical cache for prepare/apply round-trips.</summary>
    private sealed class MemoryCache : IRequestCache<StoredValue>
    {
        private readonly Dictionary<string, NodeCacheEntry<StoredValue>> _entries = [with(StringComparer.Ordinal)];

        public ValueTask<NodeCacheEntry<StoredValue>?> GetEntryAsync(CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null)
        {
            var cacheName = cacheKey.Namespace;
            var key = cacheKey.Key;
            return ValueTask.FromResult(_entries.TryGetValue(Key(cacheName, key), out var entry) ? entry : null);
        }

        public ValueTask<NodeCacheValueResult<StoredValue>> GetValueAsync(CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null)
        {
            var cacheName = cacheKey.Namespace;
            var key = cacheKey.Key;

            return _entries.TryGetValue(Key(cacheName, key), out var entry)
                ? ValueTask.FromResult(new NodeCacheValueResult<StoredValue>(true, entry.Value))
                : ValueTask.FromResult(new NodeCacheValueResult<StoredValue>(false, default));
        }

        public ValueTask<bool> RemoveAsync(string operationId, CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null)
        {
            var cacheName = cacheKey.Namespace;
            var key = cacheKey.Key;
            return _entries.Remove(Key(cacheName, key), out _) ? ValueTask.FromResult(true) : ValueTask.FromResult(false);
        }

        public ValueTask<bool> RemoveExpirationAsync(string operationId, CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null)
        {
            var cacheName = cacheKey.Namespace;
            var key = cacheKey.Key;
            return !_entries.TryGetValue(Key(cacheName, key), out var entry) || entry.ExpiresUtc == null
                ? ValueTask.FromResult(false)
                : ValueTask.FromResult(RemoveExpirationEntry(cacheName, key, entry));
        }

        public ValueTask SetEntryAsync(
            string operationId,
            CacheKey cacheKey,
            NodeCacheEntry<StoredValue> entry,
            CancellationToken cancellationToken,
            ICacheRequestContext? request = null)
        {
            var cacheName = cacheKey.Namespace;
            var key = cacheKey.Key;
            _entries[Key(cacheName, key)] = entry;
            return ValueTask.CompletedTask;
        }

        public ValueTask<bool> TouchAsync(string operationId, CacheKey cacheKey, TimeSpan expiration, CancellationToken cancellationToken, ICacheRequestContext? request = null)
        {
            var cacheName = cacheKey.Namespace;
            var key = cacheKey.Key;
            if (!_entries.TryGetValue(Key(cacheName, key), out var entry))
                return ValueTask.FromResult(false);

            _entries[Key(cacheName, key)] = new NodeCacheEntry<StoredValue> { Value = entry.Value, ExpiresUtc = DateTime.UtcNow.Add(expiration) };
            return ValueTask.FromResult(true);
        }

        public ValueTask<bool> TryAddEntryAsync(
            string operationId,
            CacheKey cacheKey,
            NodeCacheEntry<StoredValue> entry,
            CancellationToken cancellationToken,
            ICacheRequestContext? request = null)
        {
            var cacheName = cacheKey.Namespace;
            var key = cacheKey.Key;
            var keyValue = Key(cacheName, key);
            return _entries.TryAdd(keyValue, entry) ? ValueTask.FromResult(true) : ValueTask.FromResult(false);
        }

        public ValueTask<bool> UpdateAsync(string operationId, CacheKey cacheKey, StoredValue value, CancellationToken cancellationToken, ICacheRequestContext? request = null)
        {
            var cacheName = cacheKey.Namespace;
            var key = cacheKey.Key;
            var keyValue = Key(cacheName, key);
            if (!_entries.TryGetValue(keyValue, out var entry))
                return ValueTask.FromResult(false);

            _entries[keyValue] = new NodeCacheEntry<StoredValue> { Value = value, ExpiresUtc = entry.ExpiresUtc };
            return ValueTask.FromResult(true);
        }

        private static string Key(string cacheName, string key) => cacheName + "\x1F" + key;

        private bool RemoveExpirationEntry(string cacheName, string key, NodeCacheEntry<StoredValue> entry)
        {
            _entries[Key(cacheName, key)] = new NodeCacheEntry<StoredValue> { Value = entry.Value };
            return true;
        }
    }
}
