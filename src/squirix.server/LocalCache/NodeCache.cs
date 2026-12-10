using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.LocalCache.Acorin;

namespace Squirix.Server.LocalCache;

/// <summary>Exposes node-local cache operations and delegates data access to Acorin.</summary>
/// <typeparam name="T">The stored value type.</typeparam>
[ThreadSafe]
internal sealed class NodeCache<T> : ILocalCacheOwner<T>
{
    private readonly CacheStore<T> _engine;

    internal NodeCache(
        TimeProvider timeProvider,
        ICacheEntrySizeEstimator<T>? estimator,
        EvictionOptions? eviction = null,
        CacheExpiryAuthority expiry = CacheExpiryAuthority.LocalClock,
        Func<CacheKey, string>? groupForKey = null,
        long? criticalMemoryThresholdBytes = null,
        PayloadStore? payloads = null,
        bool indexRedisSlots = false)
    {
        _engine = new CacheStore<T>(timeProvider, estimator, eviction, expiry, groupForKey, criticalMemoryThresholdBytes, payloads, indexRedisSlots);
    }

    int ILocalCacheStats.EntryCount => OwnerCache.EntryCount;

    long ILocalCacheStats.EstimatedBytes => OwnerCache.EstimatedBytes;

    public ILocalCacheExpiredKeys ExpiredKeys => _engine.ExpiredKeys;

    public ILocalCacheRawReader<T> RawReader => _engine.RawReader;

    public bool HasCapacity => _engine.HasCapacity;

    private ILocalCacheOwner<T> OwnerCache => _engine;

    public IAsyncEnumerable<(CacheKey Key, NodeCacheEntry<T> Entry)> EnumerateLiveAsync(CancellationToken cancellationToken) =>
        _engine.EnumerateLiveAsync(cancellationToken);

    IAsyncEnumerable<CacheKey> ILocalCacheSnapshotReader<T>.EnumerateLiveKeysAsync(CancellationToken cancellationToken, bool includeExpired) =>
        OwnerCache.EnumerateLiveKeysAsync(cancellationToken, includeExpired);

    public IAsyncEnumerable<(CacheKey Key, NodeCacheEntry<T> Entry)> EnumerateSlotAsync(int slot, CancellationToken cancellationToken) =>
        _engine.EnumerateSlotAsync(slot, cancellationToken);

    public IAsyncEnumerable<CacheKey> EnumerateKeysAsync(int? slot, bool includeExpired, CancellationToken cancellationToken) =>
        _engine.EnumerateKeysAsync(slot, includeExpired, cancellationToken);

    public IAsyncEnumerable<CacheKey> EnumerateScanKeysAsync(string cacheName, string afterKey, CancellationToken cancellationToken) =>
        _engine.EnumerateScanKeysAsync(cacheName, afterKey, cancellationToken);

    public NodeCacheEntry<T>? GetEntry(CacheKey key, CancellationToken cancellationToken) =>
        _engine.GetEntry(key, cancellationToken);

    public NodeCacheValueResult<T> GetValue(CacheKey key, CancellationToken cancellationToken) =>
        _engine.GetValue(key, cancellationToken);

    NodeCacheValueRead<T> ILocalCacheReadOperations<T>.GetValueWithDeadline(CacheKey key, CancellationToken cancellationToken) =>
        OwnerCache.GetValueWithDeadline(key, cancellationToken);

    NodeCacheValueResult<T> ILocalCacheOwner<T>.GetValueUtf8(string cacheName, in Utf8CacheKey key, CancellationToken cancellationToken) =>
        OwnerCache.GetValueUtf8(cacheName, in key, cancellationToken);

    public ValueTask InsertRecoveryAsync(CacheKey key, NodeCacheEntry<T> entry, CancellationToken cancellationToken, int? encodedLength = null) =>
        _engine.InsertRecoveryAsync(key, entry, cancellationToken, encodedLength);

    public ValueTask<bool> RemoveRecoveryAsync(CacheKey key, CancellationToken cancellationToken) =>
        _engine.RemoveRecoveryAsync(key, cancellationToken);

    public bool Remove(CacheKey key, CancellationToken cancellationToken) =>
        _engine.Remove(key, cancellationToken);

    public bool RemoveExpiration(CacheKey key, CancellationToken cancellationToken) =>
        _engine.RemoveExpiration(key, cancellationToken);

    public void Set(CacheKey key, NodeCacheEntry<T> entry, CancellationToken cancellationToken, int? encodedLength = null) =>
        _engine.Set(key, entry, cancellationToken, encodedLength);

    public bool Touch(CacheKey key, TimeSpan expiration, CancellationToken cancellationToken) =>
        _engine.Touch(key, expiration, cancellationToken);

    public bool TryAdd(CacheKey key, NodeCacheEntry<T> entry, CancellationToken cancellationToken, int? encodedLength = null) =>
        _engine.TryAdd(key, entry, cancellationToken, encodedLength);

    bool ILocalCacheMutationOperations<T>.TryReplace(CacheKey key, NodeCacheEntry<T> entry, CancellationToken cancellationToken) =>
        OwnerCache.TryReplace(key, entry, cancellationToken);

    public bool Update(CacheKey key, T? value, CancellationToken cancellationToken) =>
        _engine.Update(key, value, cancellationToken);

    public bool CanReadWithoutRenewal(NodeCacheEntry<T> entry) => _engine.CanReadWithoutRenewal(entry);

    public ReadOnlyMemory<byte>? AccessDistributed(CacheKey key, bool refresh, CancellationToken cancellationToken) =>
        _engine.AccessDistributed(key, refresh, cancellationToken);

    public CacheKey? SelectCapacityVictim(CacheKey key) => _engine.SelectCapacityVictim(key);

    public CacheKey? SelectPressureVictim(string group) => _engine.SelectPressureVictim(group);

    public bool Upsert(
        CacheKey key,
        NodeCacheEntry<T> entry,
        int? encodedLength,
        WriteKind writeKind,
        CancellationToken cancellationToken,
        CacheKey? victim = null) =>
        _engine.Upsert(key, entry, encodedLength, writeKind, cancellationToken, victim);
}
