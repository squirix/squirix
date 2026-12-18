using System;
using System.Collections.Generic;
using System.Runtime.CompilerServices;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Errors;

namespace Squirix.Server.Acorin;

/// <summary>Owns the node-local cache and routes its operations to Acorin groups.</summary>
/// <typeparam name="T">The stored value type.</typeparam>
[ThreadSafe]
internal sealed partial class NodeCache<T> : ILocalCacheOwner<T>, ILocalCacheRawReader<T>, ILocalCacheExpiredKeys
{
    private readonly CacheGroup<T>[] _groups;
    private readonly Lock _deadlineListingLock = new();
    private readonly MemoryStore? _backing;
    private readonly PayloadStore.BackingCompaction? _compaction;
    private readonly EvictionOptions _eviction;
    private readonly Func<CacheKey, string>? _ownerForKey;

    internal NodeCache(
        TimeProvider timeProvider,
        ICacheEntrySizeEstimator<T>? estimator,
        EvictionOptions? eviction = null,
        CacheExpiryAuthority expiry = CacheExpiryAuthority.LocalClock,
        Func<CacheKey, string>? groupForKey = null,
        long? criticalMemoryThresholdBytes = null,
        PayloadStore? payloads = null)
        : this(timeProvider, estimator, (payloads, false), eviction, expiry, groupForKey, criticalMemoryThresholdBytes)
    {
    }

    internal NodeCache(
        TimeProvider timeProvider,
        ICacheEntrySizeEstimator<T>? estimator,
        (PayloadStore? Payloads, bool IndexRedisSlots) storage,
        EvictionOptions? eviction = null,
        CacheExpiryAuthority expiry = CacheExpiryAuthority.LocalClock,
        Func<CacheKey, string>? groupForKey = null,
        long? criticalMemoryThresholdBytes = null)
    {
        var payloads = storage.Payloads;
        _compaction = payloads?.Compaction;
        _backing = payloads?.BackingStore;
        _eviction = eviction ?? new EvictionOptions();
        _ownerForKey = groupForKey;
        var options = estimator == null ? null : CacheEntrySizeEstimator<T>.ForEviction(estimator, _eviction);
        var budget = options != null && criticalMemoryThresholdBytes is { } threshold ? new MemoryBudget(threshold) : null;

        _groups = new CacheGroup<T>[payloads == null ? 1 : _backing?.GroupCount ?? 16];
        for (var i = 0; i < _groups.Length; i++)
        {
            // A capacity scope can evict a key in another physical group.
            var gate = _eviction.Capacity == null && _backing != null ? MemoryStore.OwnedRecords.GroupLock(_backing, i) : null;
            _groups[i] = new CacheGroup<T>(timeProvider, options, _eviction, expiry, groupForKey, (budget, gate), storage);
        }

        Inventory = new InventoryTraversal(_groups);
        payloads?.AttachKeyedIndex(new GroupIndexes(_groups));
    }

    int ILocalCacheStats.EntryCount
    {
        get
        {
            var count = 0;
            foreach (ILocalCacheStats group in _groups)
                count += group.EntryCount;
            return count;
        }
    }

    long ILocalCacheStats.EstimatedBytes
    {
        get
        {
            var bytes = 0L;
            foreach (ILocalCacheStats group in _groups)
                bytes += group.EstimatedBytes;
            return bytes;
        }
    }

    public ILocalCacheExpiredKeys ExpiredKeys => _groups.Length == 1 ? _groups[0].ExpiredKeys : this;

    public ILocalCacheRawReader<T> RawReader => this;

    public bool HasCapacity => _eviction.Capacity != null;

    public IAsyncEnumerable<(CacheKey Key, NodeCacheEntry<T> Entry)> EnumerateLiveAsync(CancellationToken cancellationToken) =>
        _groups.Length == 1 ? _groups[0].Snapshot.EnumerateLiveAsync(cancellationToken) : Snapshots.LiveEntriesAsync(_groups, cancellationToken);

    IAsyncEnumerable<CacheKey> ILocalCacheSnapshotReader<T>.EnumerateLiveKeysAsync(CancellationToken cancellationToken) =>
        _groups.Length == 1 ? _groups[0].Snapshot.EnumerateLiveKeysAsync(cancellationToken) : Snapshots.LiveKeysAsync(_groups, cancellationToken);

    NodeCacheEntry<T>? ILocalCacheRawReader<T>.GetEntryRaw(CacheKey key, CancellationToken cancellationToken) =>
        TryRead(key, false, cancellationToken, out var read) ? read.ToEntry() : null;

    IReadOnlyList<CacheKey> ILocalCacheExpiredKeys.ListExpired(DateTime nowUtc, int max, Func<CacheKey, bool> include)
    {
        lock (_deadlineListingLock)
            return CacheGroup<T>.DeadlineIndex.ListAcrossGroups(_groups, nowUtc, max, include);
    }

    int ILocalCacheExpiredKeys.RemoveExpired()
    {
        var removed = 0;
        foreach (var group in _groups)
            removed += group.ExpiredKeys.RemoveExpired();
        return removed;
    }

    public NodeCacheEntry<T>? GetEntry(CacheKey key, CancellationToken cancellationToken) =>
        TryRead(key, true, cancellationToken, out var read) ? read.ToEntry() : null;

    public NodeCacheValueResult<T> GetValue(CacheKey key, CancellationToken cancellationToken) =>
        TryRead(key, true, cancellationToken, out var read) ? new NodeCacheValueResult<T>(true, read.Value) : default;

    NodeCacheValueRead<T> ILocalCacheReadOperations<T>.GetValueWithDeadline(CacheKey key, CancellationToken cancellationToken) =>
        TryRead(key, true, cancellationToken, out var read) ? new NodeCacheValueRead<T>(true, read.Value, read.ExpiresUtc) : default;

    NodeCacheValueResult<T> ILocalCacheOwner<T>.GetValueUtf8(string cacheName, in Utf8CacheKey key, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var lookup = new CacheLookupKey(cacheName, default, key.Bytes.Span);
        var policyGroup = HasCapacity
            ? PolicyGroup(cacheName, _ownerForKey?.Invoke(new CacheKey(cacheName, Encoding.UTF8.GetString(key.Bytes.Span))) ?? string.Empty)
            : null;
        return TryRead(in lookup, key.Hash, policyGroup, true, out var read, key.Destination) ? new NodeCacheValueResult<T>(true, read.Value) : default;
    }

    public ValueTask InsertRecoveryAsync(CacheKey key, NodeCacheEntry<T> entry, CancellationToken cancellationToken, int? encodedLength = null)
    {
        _ = Upsert(key, entry, encodedLength, WriteKind.Recovery, cancellationToken);
        return ValueTask.CompletedTask;
    }

    public ValueTask<bool> RemoveRecoveryAsync(CacheKey key, CancellationToken cancellationToken) =>
        ValueTask.FromResult(Remove(key, cancellationToken));

    public bool Remove(CacheKey key, CancellationToken cancellationToken)
    {
        using var encoded = PrepareMutation(key, stackalloc byte[256], out var group, out var prepared);
        return group.Remove(key, cancellationToken, in prepared);
    }

    public bool RemoveExpiration(CacheKey key, CancellationToken cancellationToken)
    {
        using var encoded = PrepareMutation(key, stackalloc byte[256], out var group, out var prepared);
        return group.RemoveExpiration(key, cancellationToken, in prepared);
    }

    public void Set(CacheKey key, NodeCacheEntry<T> entry, CancellationToken cancellationToken, int? encodedLength = null) =>
        _ = Upsert(key, entry, encodedLength, WriteKind.Set, cancellationToken);

    public bool Touch(CacheKey key, TimeSpan expiration, CancellationToken cancellationToken)
    {
        using var encoded = PrepareMutation(key, stackalloc byte[256], out var group, out var prepared);
        return group.Touch(key, expiration, cancellationToken, in prepared);
    }

    public bool TryAdd(CacheKey key, NodeCacheEntry<T> entry, CancellationToken cancellationToken, int? encodedLength = null) =>
        Upsert(key, entry, encodedLength, WriteKind.TryAdd, cancellationToken);

    bool ILocalCacheMutationOperations<T>.TryReplace(CacheKey key, NodeCacheEntry<T> entry, CancellationToken cancellationToken) =>
        Upsert(key, entry, null, WriteKind.TryReplace, cancellationToken);

    public bool Update(CacheKey key, T? value, CancellationToken cancellationToken)
    {
        using var encoded = PrepareMutation(key, stackalloc byte[256], out var group, out var prepared);
        var deadline = 0L;
        while (true)
        {
            try
            {
                return group.Update(key, value, cancellationToken, in prepared);
            }
            catch (ResourceExhaustedException error) when (error.BackingWriteLimit is { } limit)
            {
                if (!_compaction!.WaitForSpace(limit, ref deadline, cancellationToken))
                    throw;
            }
        }
    }

    public bool CanReadWithoutRenewal(NodeCacheEntry<T> entry) => _groups[0].CanReadWithoutRenewal(entry);

    public ReadOnlyMemory<byte>? AccessDistributed(CacheKey key, bool refresh, CancellationToken cancellationToken)
    {
        using var encoded = PrepareMutation(key, stackalloc byte[256], out var group, out var prepared);
        return group.AccessDistributed(key, refresh, cancellationToken, in prepared);
    }

    public CacheKey? SelectCapacityVictim(CacheKey key) => HasCapacity ? PolicyGroup(key.Namespace, _ownerForKey?.Invoke(key) ?? string.Empty).SelectCapacityVictim(key) : null;

    public CacheKey? SelectPressureVictim(string group)
    {
        if (!_eviction.EvictOnMemoryPressure)
            return null;

        (CacheKey Key, long Stamp)? oldest = null;
        foreach (var partition in _groups)
        {
            if (partition.SelectPressureVictim(group) is { } candidate && (oldest == null || candidate.Stamp < oldest.Value.Stamp))
                oldest = candidate;
        }

        return oldest?.Key;
    }

    public bool Upsert(
        CacheKey key,
        NodeCacheEntry<T> entry,
        int? encodedLength,
        WriteKind writeKind,
        CancellationToken cancellationToken,
        CacheKey? victim = null)
    {
        using var encoded = PrepareMutation(key, stackalloc byte[256], out var group, out var prepared);
        var deadline = 0L;
        while (true)
        {
            var retrySafe = false;
            try
            {
                return group.Upsert(key, entry, encodedLength, (writeKind, victim), in prepared, cancellationToken, out retrySafe);
            }
            catch (ResourceExhaustedException error) when (retrySafe && error.BackingWriteLimit is { } limit)
            {
                if (!_compaction!.WaitForSpace(limit, ref deadline, cancellationToken))
                    throw;
            }
        }
    }

    private KeyedSlotIndex<T>.EncodedKey PrepareMutation(CacheKey key, Span<byte> scratch, out CacheGroup<T> group, out PreparedAcorinKey prepared)
    {
        var policyGroup = HasCapacity ? PolicyGroup(key.Namespace, _ownerForKey?.Invoke(key) ?? string.Empty) : null;
        if (_backing is not { } backing)
        {
            group = policyGroup ?? _groups[key.GetHashCode() & (_groups.Length - 1)];
            prepared = default;
            return default;
        }

        var lookup = new CacheLookupKey(key.Namespace, key.Key);
        var encoded = new KeyedSlotIndex<T>.EncodedKey(in lookup, scratch);
        var hash = MemoryStore.OwnedRecords.Hash(backing, encoded.Bytes);
        group = policyGroup ?? _groups[MemoryStore.OwnedRecords.GroupFor(backing, hash)];
        prepared = new PreparedAcorinKey(encoded.Bytes, hash, null);
        return encoded;
    }

    private bool TryRead(CacheKey key, bool live, CancellationToken cancellationToken, out CacheEntryRead<T> read)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var lookup = new CacheLookupKey(key.Namespace, key.Key);
        var hash = _backing == null ? key.GetHashCode() : 0;
        return TryRead(in lookup, hash, HasCapacity ? PolicyGroup(key.Namespace, _ownerForKey?.Invoke(key) ?? string.Empty) : null, live, out read);
    }

    private bool TryRead(in CacheLookupKey lookup, int textHash, CacheGroup<T>? policyGroup, bool live, out CacheEntryRead<T> read, ValueReadBuffer? destination = null)
    {
        if (_backing is not { } backing)
            return (policyGroup ?? _groups[textHash & (_groups.Length - 1)]).Reader.TryRead(in lookup, textHash, live, out read);

        using var encoded = new KeyedSlotIndex<T>.EncodedKey(in lookup, stackalloc byte[256]);
        var hash = MemoryStore.OwnedRecords.Hash(backing, encoded.Bytes);
        var group = policyGroup ?? _groups[MemoryStore.OwnedRecords.GroupFor(backing, hash)];
        var prepared = new PreparedAcorinKey(encoded.Bytes, hash, destination);
        return group.Reader.TryRead(in lookup, textHash, live, out read, in prepared);
    }

    /// <summary>Routes an entire eviction scope to one group so insertion and eviction use the same lock.</summary>
    /// <param name="scope">The policy namespace.</param>
    /// <param name="owner">The original replication owner.</param>
    /// <returns>The group responsible for this eviction scope.</returns>
    private CacheGroup<T> PolicyGroup(string scope, string owner) =>
        _groups[HashCode.Combine(scope, owner) & (_groups.Length - 1)];

    private static class Snapshots
    {
        internal static async IAsyncEnumerable<(CacheKey Key, NodeCacheEntry<T> Entry)> LiveEntriesAsync(
            CacheGroup<T>[] groups, [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            foreach (var group in groups)
            {
                if (group.IsEmpty)
                    continue;

                await foreach (var entry in group.Snapshot.EnumerateLiveAsync(cancellationToken).ConfigureAwait(false))
                    yield return entry;
            }
        }

        internal static async IAsyncEnumerable<CacheKey> LiveKeysAsync(
            CacheGroup<T>[] groups, [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            foreach (var group in groups)
            {
                if (group.IsEmpty)
                    continue;

                await foreach (var key in group.Snapshot.EnumerateLiveKeysAsync(cancellationToken).ConfigureAwait(false))
                    yield return key;
            }
        }
    }

    private sealed class GroupIndexes : IDisposable
    {
        private readonly CacheGroup<T>[] _groups;

        internal GroupIndexes(CacheGroup<T>[] groups)
        {
            _groups = groups;
        }

        public void Dispose()
        {
            foreach (var group in _groups)
                group.Keyed?.Dispose();
        }
    }
}
