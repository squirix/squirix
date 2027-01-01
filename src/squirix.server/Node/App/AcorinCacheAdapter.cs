using System;
using System.Collections.Generic;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Cache;
using Squirix.Server.Acorin.Disk;
using Squirix.Server.Acorin.Layout;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.Core;
using Squirix.Server.Errors;

namespace Squirix.Server.Node.App;

/// <summary>Consumer-side adapter over the Acorin engine: converts types and translates engine exceptions at the boundary.</summary>
/// <typeparam name="T">The stored value type.</typeparam>
internal sealed class AcorinCacheAdapter<T> : ICacheOwner<T>, ICacheRawReader<T>, ICacheExpiredKeys
{
    private readonly NodeCache<T>? _cache;
    private readonly TimeProvider _clock;
    private readonly ICacheSlotInventory<T> _inventory;
    private readonly PayloadStore? _payloads;
    private readonly NodeCache<SlotValue>? _storedCache;

    internal AcorinCacheAdapter(NodeCache<T> cache, TimeProvider clock)
    {
        ArgumentNullException.ThrowIfNull(cache);
        ArgumentNullException.ThrowIfNull(clock);
        _cache = cache;
        _clock = clock;
        _inventory = new SlotInventoryAdapter(this);
    }

    internal AcorinCacheAdapter(NodeCache<SlotValue> cache, TimeProvider clock, PayloadStore? payloads = null)
    {
        ArgumentNullException.ThrowIfNull(cache);
        ArgumentNullException.ThrowIfNull(clock);
        _storedCache = cache;
        _payloads = payloads;
        _clock = clock;
        _inventory = new SlotInventoryAdapter(this);
    }

    bool ICacheOwner<T>.CanOperateWithoutBacking => _payloads?.AllowsResidentFallback ?? false;

    int ICacheStats.EntryCount => _storedCache?.EntryCount ?? _cache!.EntryCount;

    long ICacheStats.EstimatedBytes => _storedCache?.EstimatedBytes ?? _cache!.EstimatedBytes;

    ICacheExpiredKeys ICacheOwner<T>.ExpiredKeys => this;

    bool ICacheOwner<T>.HasCapacity => _storedCache?.HasCapacity ?? _cache!.HasCapacity;

    ICacheSlotInventory<T> ICacheOwner<T>.Inventory => _inventory;

    ICacheRawReader<T> ICacheOwner<T>.RawReader => this;

    internal int MutationGroupCount => _storedCache?.Inventory.PartitionCount ?? _cache!.Inventory.PartitionCount;

    ReadOnlyMemory<byte>? ICacheOwner<T>.AccessDistributed(CacheKey key, bool refresh, CancellationToken cancellationToken) => Call(
        (this, key, refresh, cancellationToken),
        static s =>
        {
            var (adapter, cacheKey, shouldRefresh, token) = s;
            return adapter._storedCache != null
                ? adapter._storedCache.AccessDistributed(cacheKey.ToSlot(), shouldRefresh, token)
                : adapter._cache!.AccessDistributed(cacheKey.ToSlot(), shouldRefresh, token);
        });

    bool ICacheOwner<T>.CanReadWithoutRenewal(NodeCacheEntry<T> entry) => Call(
        (this, entry),
        static s =>
        {
            var (adapter, cacheEntry) = s;
            var materialized = adapter.Materialize(cacheEntry);
            return adapter._storedCache?.CanReadWithoutRenewal(adapter.ToStoredValue(materialized.Value), materialized.ExpiresUtc) ??
                   adapter._cache!.CanReadWithoutRenewal(materialized.Value, materialized.ExpiresUtc);
        });

    async IAsyncEnumerable<(CacheKey Key, NodeCacheEntry<T> Entry)> ICacheSnapshotReader<T>.EnumerateLiveAsync([EnumeratorCancellation] CancellationToken cancellationToken)
    {
        if (_storedCache != null)
        {
            await foreach (var (key, entry) in _storedCache.EnumerateLiveAsync(cancellationToken).ConfigureAwait(false))
                yield return (key.ToCore(), FromStoredEntry(entry)!);
        }
        else
        {
            await foreach (var (key, entry) in _cache!.EnumerateLiveAsync(cancellationToken).ConfigureAwait(false))
                yield return (key.ToCore(), entry.ToCore());
        }
    }

    async IAsyncEnumerable<CacheKey> ICacheSnapshotReader<T>.EnumerateLiveKeysAsync([EnumeratorCancellation] CancellationToken cancellationToken, bool includeExpired)
    {
        if (_storedCache != null)
        {
            await foreach (var key in _storedCache.EnumerateLiveKeysAsync(cancellationToken, includeExpired).ConfigureAwait(false))
                yield return key.ToCore();
        }
        else
        {
            await foreach (var key in _cache!.EnumerateLiveKeysAsync(cancellationToken, includeExpired).ConfigureAwait(false))
                yield return key.ToCore();
        }
    }

    NodeCacheEntry<T>? ICacheReadOperations<T>.GetEntry(CacheKey key, CancellationToken cancellationToken) => Call(
        (this, key, cancellationToken),
        static s =>
        {
            var (adapter, cacheKey, token) = s;
            if (adapter._storedCache != null)
            {
                var storedRead = adapter._storedCache.GetEntryRead(cacheKey.ToSlot(), token);
                return storedRead == null
                    ? null
                    : new NodeCacheEntry<T>(adapter.FromStoredValue(storedRead.Value.Value), storedRead.Value.Version, storedRead.Value.ExpiresUtc, null, storedRead.Value.Tags)
                    {
                        ReplicaOrigin = AcorinConversions.ToCoreOrigin(storedRead.Value.ReplicaOrigin),
                        InheritedVersion = AcorinConversions.ToCoreInherited(storedRead.Value.InheritedVersion),
                    };
            }

            var read = adapter._cache!.GetEntryRead(cacheKey.ToSlot(), token);
            return read?.ToCoreEntry();
        });

    NodeCacheEntry<T>? ICacheRawReader<T>.GetEntryRaw(CacheKey key, CancellationToken cancellationToken) => Call(
        (this, key, cancellationToken),
        static s =>
        {
            var (adapter, cacheKey, token) = s;
            return adapter._storedCache != null
                ? adapter.FromStoredEntry(adapter._storedCache.GetEntryRaw(cacheKey.ToSlot(), token))
                : FromSlotEntry(adapter._cache!.GetEntryRaw(cacheKey.ToSlot(), token));
        });

    NodeCacheValueResult<T> ICacheReadOperations<T>.GetValue(CacheKey key, CancellationToken cancellationToken) => Call(
        (this, key, cancellationToken),
        static s =>
        {
            var (adapter, cacheKey, token) = s;
            if (adapter._storedCache == null)
                return FromSlotResult(adapter._cache!.GetValue(cacheKey.ToSlot(), token));
            var result = adapter._storedCache.GetValue(cacheKey.ToSlot(), token);
            return new NodeCacheValueResult<T>(result.Found, adapter.FromStoredValue(result.Value));
        });

    NodeCacheValueResult<T> ICacheOwner<T>.GetValueUtf8(string cacheName, in Utf8CacheKey key, CancellationToken cancellationToken)
    {
        return Call((this, cacheName, key, cancellationToken), static state =>
        {
            var (adapter, name, utf8Key, token) = state;
            var slotKey = new SlotUtf8Key(utf8Key.Bytes, utf8Key.Hash) { Destination = utf8Key.Destination == null ? null : new ReadBuffer() };
            if (adapter._storedCache == null)
                return FromSlotResult(adapter._cache!.GetValueUtf8(name, in slotKey, token));
            var result = adapter._storedCache.GetValueUtf8(name, in slotKey, token);
            return new NodeCacheValueResult<T>(result.Found, adapter.FromStoredValue(result.Value));
        });
    }

    NodeCacheValueRead<T> ICacheReadOperations<T>.GetValueWithDeadline(CacheKey key, CancellationToken cancellationToken) => Call(
        (this, key, cancellationToken),
        static s =>
        {
            var (adapter, cacheKey, token) = s;
            if (adapter._storedCache != null)
            {
                var read = adapter._storedCache.GetValueWithDeadline(cacheKey.ToSlot(), token);
                return new NodeCacheValueRead<T>(read.Found, adapter.FromStoredValue(read.Value), read.ExpiresUtc);
            }

            var slotRead = adapter._cache!.GetValueWithDeadline(cacheKey.ToSlot(), token);
            return new NodeCacheValueRead<T>(slotRead.Found, slotRead.Value, slotRead.ExpiresUtc);
        });

    ValueTask ICacheRecovery<T>.InsertRecoveryAsync(CacheKey key, NodeCacheEntry<T> entry, CancellationToken cancellationToken, int? encodedLength) => Call(
        (this, key, entry, cancellationToken, encodedLength),
        static s =>
        {
            var (adapter, cacheKey, cacheEntry, token, length) = s;
            var materialized = adapter.Materialize(cacheEntry);
            return adapter._storedCache?.InsertRecoveryAsync(cacheKey.ToSlot(), ToWrite(materialized, adapter.ToStoredValue(materialized.Value)), token, length) ??
                   adapter._cache!.InsertRecoveryAsync(cacheKey.ToSlot(), ToWrite(materialized, materialized.Value), token, length);
        });

    (bool Exists, CacheKey? Victim) ICacheOwner<T>.InspectGrant(CacheKey key, string group) => Call(
        (this, key, group),
        static s =>
        {
            var (adapter, cacheKey, owner) = s;
            var grant = adapter._storedCache != null ? adapter._storedCache.InspectGrant(cacheKey.ToSlot(), owner) : adapter._cache!.InspectGrant(cacheKey.ToSlot(), owner);
            return grant is { } decision ? (decision.Exists, decision.Victim?.ToCore()) : throw ServerOpContract.SlotTransferInProgress();
        });

    IReadOnlyList<CacheKey> ICacheExpiredKeys.ListExpired(DateTime nowUtc, int max, Func<CacheKey, bool> include) => Call(
        (this, nowUtc, max, include),
        static s =>
        {
            var (adapter, now, limit, predicate) = s;
            var keys = adapter._storedCache != null
                ? adapter._storedCache.ListExpired(now, limit, predicate, static (filter, slot) => filter(slot.ToCore()))
                : adapter._cache!.ListExpired(now, limit, predicate, static (filter, slot) => filter(slot.ToCore()));
            if (keys.Count == 0)
                return [];

            var result = new CacheKey[keys.Count];
            for (var i = 0; i < result.Length; i++)
                result[i] = keys[i].ToCore();
            return result;
        });

    bool ICacheMutationOperations<T>.Remove(CacheKey key, CancellationToken cancellationToken) => Call(
        (this, key, cancellationToken),
        static s =>
        {
            var (adapter, cacheKey, token) = s;
            return adapter._storedCache?.Remove(cacheKey.ToSlot(), token) ?? adapter._cache!.Remove(cacheKey.ToSlot(), token);
        });

    bool ICacheMutationOperations<T>.RemoveExpiration(CacheKey key, CancellationToken cancellationToken) => Call(
        (this, key, cancellationToken),
        static s =>
        {
            var (adapter, cacheKey, token) = s;
            return adapter._storedCache?.RemoveExpiration(cacheKey.ToSlot(), token) ?? adapter._cache!.RemoveExpiration(cacheKey.ToSlot(), token);
        });

    int ICacheExpiredKeys.RemoveExpired() => Call(this, static adapter => adapter._storedCache?.RemoveExpired() ?? adapter._cache!.RemoveExpired());

    ValueTask<bool> ICacheRecovery<T>.RemoveRecoveryAsync(CacheKey key, CancellationToken cancellationToken) => ValueTask.FromResult(
        Call(
            (this, key, cancellationToken),
            static s =>
            {
                var (adapter, cacheKey, token) = s;
                return adapter._storedCache?.Remove(cacheKey.ToSlot(), token) ?? adapter._cache!.Remove(cacheKey.ToSlot(), token);
            }));

    ValueTask<(long? Member, long Version, bool Expiring, int Free)> ICapacityPolicy.InspectCapacityAsync(CacheKey key) =>
        _storedCache?.InspectCapacityAsync(key.ToSlot()) ?? _cache!.InspectCapacityAsync(key.ToSlot());

    CacheKey? ICapacityPolicy.SelectCapacityVictim(CacheKey key) => Call(
        (this, key),
        static s =>
        {
            var (adapter, cacheKey) = s;
            return adapter._storedCache != null
                ? adapter._storedCache.SelectCapacityVictim(cacheKey.ToSlot())?.ToCore()
                : adapter._cache!.SelectCapacityVictim(cacheKey.ToSlot())?.ToCore();
        });

    CacheKey? ICacheOwner<T>.SelectPressureVictim(string group) => Call(
        (this, group),
        static s =>
        {
            var (adapter, policyGroup) = s;
            return adapter._storedCache != null ? adapter._storedCache.SelectPressureVictim(policyGroup)?.ToCore() : adapter._cache!.SelectPressureVictim(policyGroup)?.ToCore();
        });

    void ICacheMutationOperations<T>.Set(CacheKey key, NodeCacheEntry<T> entry, CancellationToken cancellationToken, int? encodedLength) => CallVoid(
        (this, key, entry, cancellationToken, encodedLength),
        static s =>
        {
            var (adapter, cacheKey, cacheEntry, token, length) = s;
            var materialized = adapter.Materialize(cacheEntry);
            if (adapter._storedCache != null)
                adapter._storedCache.Set(cacheKey.ToSlot(), ToWrite(materialized, adapter.ToStoredValue(materialized.Value)), token, length);
            else
                adapter._cache!.Set(cacheKey.ToSlot(), ToWrite(materialized, materialized.Value), token, length);
        });

    bool ICacheOwner<T>.SetJournaled(CacheKey key, NodeCacheEntry<T> entry, int? encodedLength, CancellationToken cancellationToken, CacheKey? victim) => Call(
        (this, key, entry, encodedLength, cancellationToken, victim),
        static s =>
        {
            var (adapter, cacheKey, cacheEntry, length, token, victimKey) = s;
            var materialized = adapter.Materialize(cacheEntry);
            return adapter._storedCache?.Upsert(
                cacheKey.ToSlot(),
                ToWrite(materialized, adapter.ToStoredValue(materialized.Value)),
                length,
                WriteKind.JournaledSet,
                token,
                victimKey?.ToSlot()) ?? adapter._cache!.Upsert(
                cacheKey.ToSlot(),
                ToWrite(materialized, materialized.Value),
                length,
                WriteKind.JournaledSet,
                token,
                victimKey?.ToSlot());
        });

    bool ICacheMutationOperations<T>.Touch(CacheKey key, TimeSpan expiration, CancellationToken cancellationToken) => Call(
        (this, key, expiration, cancellationToken),
        static s =>
        {
            var (adapter, cacheKey, ttl, token) = s;
            return adapter._storedCache?.Touch(cacheKey.ToSlot(), ttl, token) ?? adapter._cache!.Touch(cacheKey.ToSlot(), ttl, token);
        });

    bool ICacheMutationOperations<T>.TryAdd(CacheKey key, NodeCacheEntry<T> entry, CancellationToken cancellationToken, int? encodedLength) => Call(
        (this, key, entry, cancellationToken, encodedLength),
        static s =>
        {
            var (adapter, cacheKey, cacheEntry, token, length) = s;
            var materialized = adapter.Materialize(cacheEntry);
            return adapter._storedCache?.TryAdd(cacheKey.ToSlot(), ToWrite(materialized, adapter.ToStoredValue(materialized.Value)), token, length) ??
                   adapter._cache!.TryAdd(cacheKey.ToSlot(), ToWrite(materialized, materialized.Value), token, length);
        });

    bool ICacheOwner<T>.TryAddJournaled(CacheKey key, NodeCacheEntry<T> entry, int? encodedLength, CancellationToken cancellationToken, CacheKey? victim) => Call(
        (this, key, entry, encodedLength, cancellationToken, victim),
        static s =>
        {
            var (adapter, cacheKey, cacheEntry, length, token, victimKey) = s;
            var materialized = adapter.Materialize(cacheEntry);
            return adapter._storedCache?.Upsert(
                cacheKey.ToSlot(),
                ToWrite(materialized, adapter.ToStoredValue(materialized.Value)),
                length,
                WriteKind.JournaledTryAdd,
                token,
                victimKey?.ToSlot()) ?? adapter._cache!.Upsert(
                cacheKey.ToSlot(),
                ToWrite(materialized, materialized.Value),
                length,
                WriteKind.JournaledTryAdd,
                token,
                victimKey?.ToSlot());
        });

    bool ICacheMutationOperations<T>.TryReplace(CacheKey key, NodeCacheEntry<T> entry, CancellationToken cancellationToken) => Call(
        (this, key, entry, cancellationToken),
        static s =>
        {
            var (adapter, cacheKey, cacheEntry, token) = s;
            var materialized = adapter.Materialize(cacheEntry);
            return adapter._storedCache?.TryReplace(cacheKey.ToSlot(), ToWrite(materialized, adapter.ToStoredValue(materialized.Value)), token) ??
                   adapter._cache!.TryReplace(cacheKey.ToSlot(), ToWrite(materialized, materialized.Value), token);
        });

    bool ICacheMutationOperations<T>.Update(CacheKey key, T? value, CancellationToken cancellationToken) => Call(
        (this, key, value, cancellationToken),
        static s =>
        {
            var (adapter, cacheKey, cacheValue, token) = s;
            return adapter._storedCache?.Update(cacheKey.ToSlot(), adapter.ToStoredValue(cacheValue), token) ?? adapter._cache!.Update(cacheKey.ToSlot(), cacheValue, token);
        });

    internal long ReadCharge(CacheKey key) => _storedCache?.ReadCharge(key.ToSlot()) ?? _cache!.ReadCharge(key.ToSlot());

    internal int MutationGroupIndex(CacheKey key) => _storedCache?.MutationGroupIndex(key.ToSlot()) ?? _cache!.MutationGroupIndex(key.ToSlot());

    private static TResult Call<TState, TResult>(TState state, Func<TState, TResult> action)
    {
        try
        {
            return action(state);
        }
        catch (PressureException rejection)
        {
            throw new ResourceExhaustedException(rejection.Message, rejection, rejection.BackingWriteLimit, rejection.WasCritical, rejection.IsTryAdd);
        }
        catch (DataLossException ex)
        {
            throw new ServerCallException(FrameStatus.DataLoss, ex.Message);
        }
    }

    private static void CallVoid<TState>(TState state, Action<TState> action)
    {
        try
        {
            action(state);
        }
        catch (PressureException rejection)
        {
            throw new ResourceExhaustedException(rejection.Message, rejection, rejection.BackingWriteLimit, rejection.WasCritical, rejection.IsTryAdd);
        }
        catch (DataLossException ex)
        {
            throw new ServerCallException(FrameStatus.DataLoss, ex.Message);
        }
    }

    private static NodeCacheEntry<T>? FromSlotEntry(SlotEntry<T>? entry) => entry?.ToCore();

    private static NodeCacheValueResult<T> FromSlotResult(SlotReadResult<T> result) => new(result.Found, result.Value);

    private static EntryWrite<TValue> ToWrite<TValue>(NodeCacheEntry<T> entry, TValue? value) => new(
        value,
        entry.Version,
        entry.ExpiresUtc,
        entry.Expiration,
        entry.Tags,
        AcorinConversions.ToEntryOrigin(entry.ReplicaOrigin),
        AcorinConversions.ToEntryInherited(entry.InheritedVersion));

    private NodeCacheEntry<T>? FromStoredEntry(SlotEntry<SlotValue>? entry) => entry == null
        ? null
        : new NodeCacheEntry<T>(FromStoredValue(entry.Value), entry.Version, entry.ExpiresUtc, entry.Expiration, entry.Tags)
        {
            ReplicaOrigin = AcorinConversions.ToCoreOrigin(entry.ReplicaOrigin),
            InheritedVersion = AcorinConversions.ToCoreInherited(entry.InheritedVersion),
        };

    private T? FromStoredValue(SlotValue value)
    {
        if (_storedCache == null)
            return default;

        var stored = AcorinConversions.ToStoredValue(value);
        return Unsafe.As<StoredValue, T?>(ref stored);
    }

    private NodeCacheEntry<T> Materialize(NodeCacheEntry<T> entry) => entry.PendingWrite is { } write ? write.Materialize<T>(_clock.GetUtcNow().UtcDateTime) : entry;

    private SlotValue ToStoredValue(T? value)
    {
        if (_storedCache == null)
            return default;

        return value is StoredValue stored ? AcorinConversions.ToSlotValue(stored) : default;
    }

    private sealed class SlotInventoryAdapter : ICacheSlotInventory<T>
    {
        private readonly AcorinCacheAdapter<T> _owner;

        internal SlotInventoryAdapter(AcorinCacheAdapter<T> owner)
        {
            _owner = owner;
        }

        public async IAsyncEnumerable<CacheKey> EnumerateKeysAsync(int slot, bool includeExpired, [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            if (_owner._storedCache != null)
            {
                await foreach (var key in _owner._storedCache.Inventory.EnumerateKeysAsync(slot, includeExpired, cancellationToken).ConfigureAwait(false))
                    yield return key.ToCore();
            }
            else
            {
                await foreach (var key in _owner._cache!.Inventory.EnumerateKeysAsync(slot, includeExpired, cancellationToken).ConfigureAwait(false))
                    yield return key.ToCore();
            }
        }

        public IAsyncEnumerable<string> EnumerateScanKeysAsync(string cacheName, string afterKey, CancellationToken cancellationToken) => _owner._storedCache != null
            ? _owner._storedCache.Inventory.EnumerateScanKeysAsync(cacheName, afterKey, cancellationToken)
            : _owner._cache!.Inventory.EnumerateScanKeysAsync(cacheName, afterKey, cancellationToken);

        public async IAsyncEnumerable<(CacheKey Key, NodeCacheEntry<T> Entry)> EnumerateSlotAsync(int slot, [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            if (_owner._storedCache != null)
            {
                await foreach (var (key, entry) in _owner._storedCache.Inventory.EnumerateSlotAsync(slot, cancellationToken).ConfigureAwait(false))
                    yield return (key.ToCore(), _owner.FromStoredEntry(entry)!);
            }
            else
            {
                await foreach (var (key, entry) in _owner._cache!.Inventory.EnumerateSlotAsync(slot, cancellationToken).ConfigureAwait(false))
                    yield return (key.ToCore(), entry.ToCore());
            }
        }
    }
}
