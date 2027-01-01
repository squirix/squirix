using System;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin.Cache;
using Squirix.Server.Acorin.Disk;
using Squirix.Server.Acorin.Index;
using Squirix.Server.Acorin.Layout;
using Squirix.Server.Acorin.Memory;
using Squirix.Server.Acorin.Primitives;

namespace Squirix.Server.Acorin;

/// <summary>Owns the node-local cache and routes its operations to Acorin groups.</summary>
/// <typeparam name="T">The stored value type.</typeparam>
[SuppressMessage(
    "Maintainability",
    "SQR0002",
    Justification = "Each member is one gated entry point of the node-cache facade over its groups; moving some to another type would split the groups-owned invariants.")]
internal sealed partial class NodeCache<T>
{
    private readonly MemoryStore? _backing;
    private readonly PayloadStore.BackingCompaction? _compaction;
    private readonly Lock _deadlineListingLock = new();
    private readonly AdmissionBounds _eviction;
    private readonly Group<T>[] _groups;

    internal NodeCache(
        TimeProvider timeProvider,
        IEntrySizeEstimator<T>? estimator,
        AdmissionBounds? eviction = null,
        DeadlineAuthority expiry = DeadlineAuthority.LocalClock,
        Func<string, string, string>? groupForKey = null,
        long? criticalMemoryThresholdBytes = null,
        PayloadStore? payloads = null)
        : this(timeProvider, estimator, (payloads, false), eviction, expiry, groupForKey, criticalMemoryThresholdBytes)
    {
    }

    internal NodeCache(
        TimeProvider timeProvider,
        IEntrySizeEstimator<T>? estimator,
        (PayloadStore? Payloads, bool IndexRedisSlots) storage,
        AdmissionBounds? eviction = null,
        DeadlineAuthority expiry = DeadlineAuthority.LocalClock,
        Func<string, string, string>? groupForKey = null,
        long? criticalMemoryThresholdBytes = null)
    {
        var payloads = storage.Payloads;
        if (payloads != null && typeof(T) != typeof(SlotValue))
            throw new NotSupportedException("A payload-backed Acorin cache supports only SlotValue values.");
        _compaction = payloads?.Compaction;
        _backing = payloads?.BackingStore;
        _eviction = eviction ?? new AdmissionBounds();
        var options = estimator == null ? null : EntrySizeEstimator<T>.ForEviction(estimator, _eviction);
        var budget = options != null && criticalMemoryThresholdBytes is { } threshold ? new Budget(threshold) : null;

        _groups = new Group<T>[payloads == null ? 1 : _backing?.GroupCount ?? 16];
        for (var i = 0; i < _groups.Length; i++)
        {
            // A capacity scope can evict a key in another physical group.
            var gate = _eviction.Capacity == null && _backing != null ? MemoryStore.OwnedRecords.GroupLock(_backing, i) : null;
            _groups[i] = new Group<T>(timeProvider, options, _eviction, expiry, groupForKey, (budget, gate), storage);
        }

        Inventory = new InventoryTraversal(_groups);
        payloads?.AttachKeyedIndex(new GroupIndexes(_groups));
    }

    internal int EntryCount
    {
        get
        {
            var count = 0;
            foreach (var group in _groups)
                count += group.EntryCount;
            return count;
        }
    }

    internal long EstimatedBytes
    {
        get
        {
            var bytes = 0L;
            foreach (var group in _groups)
                bytes += group.EstimatedBytes;
            return bytes;
        }
    }

    internal bool HasCapacity => _eviction.Capacity != null;

    internal ReadOnlyMemory<byte>? AccessDistributed(SlotKey key, bool refresh, CancellationToken cancellationToken)
    {
        using var encoded = PrepareMutation(key, stackalloc byte[256], out var group, out var prepared);
        return group.AccessDistributed(key, refresh, cancellationToken, in prepared);
    }

    internal bool CanReadWithoutRenewal(SlotEntry<T> entry) => _groups[0].CanReadWithoutRenewal(entry);

    internal bool CanReadWithoutRenewal(T? value, DateTime? expiresUtc) => _groups[0].CanReadWithoutRenewal(value, expiresUtc);

    internal IAsyncEnumerable<(SlotKey Key, SlotEntry<T> Entry)> EnumerateLiveAsync(CancellationToken cancellationToken) => _groups.Length == 1
        ? _groups[0].Snapshot.EnumerateLiveAsync(cancellationToken)
        : Snapshots.LiveEntriesAsync(_groups, cancellationToken);

    internal IAsyncEnumerable<SlotKey> EnumerateLiveKeysAsync(CancellationToken cancellationToken, bool includeExpired = false) => _groups.Length == 1
        ? _groups[0].Snapshot.EnumerateLiveKeysAsync(cancellationToken, includeExpired)
        : Snapshots.LiveKeysAsync(_groups, cancellationToken, includeExpired);

    internal SlotEntry<T>? GetEntry(SlotKey key, CancellationToken cancellationToken) => TryRead(key, true, cancellationToken, out var read) ? read.ToSlotEntry() : null;

    internal long ReadCharge(SlotKey key)
    {
        // Read the charge without fetching a spilled value for a blind set.
        using var encoded = PrepareMutation(key, stackalloc byte[256], out var group, out var prepared);
        return group.ReadCharge(key, in prepared);
    }

    internal SlotEntry<T>? GetEntryRaw(SlotKey key, CancellationToken cancellationToken) => TryRead(key, false, cancellationToken, out var read) ? read.ToSlotEntry() : null;

    internal CacheEntryRead<T>? GetEntryRead(SlotKey key, CancellationToken cancellationToken) => TryRead(key, true, cancellationToken, out var read) ? read : null;

    internal SlotReadResult<T> GetValue(SlotKey key, CancellationToken cancellationToken) =>
        TryRead(key, true, cancellationToken, out var read) ? new SlotReadResult<T>(true, read.Value) : default;

    internal SlotReadResult<T> GetValueUtf8(string cacheName, in SlotUtf8Key key, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var lookup = new CacheLookupKey(cacheName, default, key.Bytes.Span);
        var policyGroup = HasCapacity ? PolicyGroup(cacheName) : null;
        return TryRead(in lookup, key.Hash, policyGroup, true, out var read, key.Destination) ? new SlotReadResult<T>(true, read.Value) : default;
    }

    internal SlotRead<T> GetValueWithDeadline(SlotKey key, CancellationToken cancellationToken) =>
        TryRead(key, true, cancellationToken, out var read) ? new SlotRead<T>(true, read.Value, read.ExpiresUtc) : default;

    internal ValueTask InsertRecoveryAsync(SlotKey key, SlotEntry<T> entry, CancellationToken cancellationToken, int? encodedLength = null) =>
        InsertRecoveryAsync(key, entry.ToEntryWrite(), cancellationToken, encodedLength);

    internal ValueTask InsertRecoveryAsync(SlotKey key, EntryWrite<T> entry, CancellationToken cancellationToken, int? encodedLength = null)
    {
        _ = Upsert(key, entry, encodedLength, WriteKind.Recovery, cancellationToken);
        return ValueTask.CompletedTask;
    }

    internal (bool Exists, SlotKey? Victim)? InspectGrant(SlotKey key, string group) => HasCapacity ? PolicyGroup(key.Namespace).InspectGrant(key, group) : null;

    internal IReadOnlyList<SlotKey> ListExpired(DateTime nowUtc, int max, Func<SlotKey, bool> include)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(max);
        ArgumentNullException.ThrowIfNull(include);
        return ListExpired(nowUtc, max, include, static (predicate, key) => predicate(key));
    }

    internal IReadOnlyList<SlotKey> ListExpired<TState>(DateTime nowUtc, int max, TState state, Func<TState, SlotKey, bool> include)
    {
        lock (_deadlineListingLock)
            return Group<T>.DeadlineIndex.ListAcrossGroups(_groups, nowUtc, max, state, include);
    }

    internal int PolicyGroupIndex(string scope) => StringComparer.Ordinal.GetHashCode(scope) & (_groups.Length - 1);

    internal bool Remove(SlotKey key, CancellationToken cancellationToken)
    {
        using var encoded = PrepareMutation(key, stackalloc byte[256], out var group, out var prepared);
        return group.Remove(key, cancellationToken, in prepared);
    }

    internal bool RemoveExpiration(SlotKey key, CancellationToken cancellationToken)
    {
        using var encoded = PrepareMutation(key, stackalloc byte[256], out var group, out var prepared);
        return group.RemoveExpiration(key, cancellationToken, in prepared);
    }

    internal int RemoveExpired()
    {
        var removed = 0;
        foreach (var group in _groups)
            removed += group.ExpiredKeys.RemoveExpired();
        return removed;
    }

    internal ValueTask<bool> RemoveRecoveryAsync(SlotKey key, CancellationToken cancellationToken) => ValueTask.FromResult(Remove(key, cancellationToken));

    internal ValueTask<(long? Member, long Version, bool Expiring, int Free)> InspectCapacityAsync(SlotKey key) =>
        PolicyGroup(key.Namespace).InspectCapacityAsync(key);

    internal SlotKey? SelectCapacityVictim(SlotKey key) => HasCapacity ? PolicyGroup(key.Namespace).SelectCapacityVictim(key) : null;

    internal SlotKey? SelectPressureVictim(string group)
    {
        if (!_eviction.EvictOnMemoryPressure)
            return null;

        (SlotKey Key, long Stamp)? oldest = null;
        foreach (var partition in _groups)
        {
            if (partition.SelectPressureVictim(group) is { } candidate && (oldest == null || candidate.Stamp < oldest.Value.Stamp))
                oldest = candidate;
        }

        return oldest?.Key;
    }

    internal void Set(SlotKey key, SlotEntry<T> entry, CancellationToken cancellationToken, int? encodedLength = null) =>
        Set(key, entry.ToEntryWrite(), cancellationToken, encodedLength);

    internal void Set(SlotKey key, EntryWrite<T> entry, CancellationToken cancellationToken, int? encodedLength = null) =>
        _ = Upsert(key, entry, encodedLength, WriteKind.Set, cancellationToken);

    internal bool Touch(SlotKey key, TimeSpan expiration, CancellationToken cancellationToken)
    {
        using var encoded = PrepareMutation(key, stackalloc byte[256], out var group, out var prepared);
        return group.Touch(key, expiration, cancellationToken, in prepared);
    }

    internal bool TryAdd(SlotKey key, SlotEntry<T> entry, CancellationToken cancellationToken, int? encodedLength = null) =>
        TryAdd(key, entry.ToEntryWrite(), cancellationToken, encodedLength);

    internal bool TryAdd(SlotKey key, EntryWrite<T> entry, CancellationToken cancellationToken, int? encodedLength = null) =>
        Upsert(key, entry, encodedLength, WriteKind.TryAdd, cancellationToken);

    internal bool TryReplace(SlotKey key, SlotEntry<T> entry, CancellationToken cancellationToken) => TryReplace(key, entry.ToEntryWrite(), cancellationToken);

    internal bool TryReplace(SlotKey key, EntryWrite<T> entry, CancellationToken cancellationToken) => Upsert(key, entry, null, WriteKind.TryReplace, cancellationToken);

    internal bool Update(SlotKey key, T? value, CancellationToken cancellationToken)
    {
        using var encoded = PrepareMutation(key, stackalloc byte[256], out var group, out var prepared);
        var deadline = 0L;
        while (true)
        {
            try
            {
                return group.Update(key, value, cancellationToken, in prepared);
            }
            catch (PressureException error) when (error.BackingWriteLimit is { } limit)
            {
                if (!_compaction!.WaitForSpace(limit, ref deadline, cancellationToken))
                    throw;
            }
        }
    }

    internal bool Upsert(SlotKey key, SlotEntry<T> entry, int? encodedLength, WriteKind writeKind, CancellationToken cancellationToken, SlotKey? victim = null) =>
        Upsert(key, entry.ToEntryWrite(), encodedLength, writeKind, cancellationToken, victim);

    internal bool Upsert(SlotKey key, EntryWrite<T> entry, int? encodedLength, WriteKind writeKind, CancellationToken cancellationToken, SlotKey? victim = null)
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
            catch (PressureException error) when (retrySafe && error.BackingWriteLimit is { } limit)
            {
                if (!_compaction!.WaitForSpace(limit, ref deadline, cancellationToken))
                    throw;
            }
        }
    }

    /// <summary>Keep capacity writes and their victims under one lock. A handoff changes the eviction queue, never the physical partition.</summary>
    /// <param name="scope">The policy namespace.</param>
    /// <returns>The group responsible for this eviction scope.</returns>
    private Group<T> PolicyGroup(string scope) => _groups[PolicyGroupIndex(scope)];

    private KeyedSlotIndex<T>.EncodedKey PrepareMutation(SlotKey key, Span<byte> scratch, out Group<T> group, out PreparedAcorinKey prepared)
    {
        var encoded = PrepareRoute(key, scratch, out var index, out prepared);
        group = _groups[index];
        return encoded;
    }

    private KeyedSlotIndex<T>.EncodedKey PrepareRoute(SlotKey key, Span<byte> scratch, out int index, out PreparedAcorinKey prepared)
    {
        if (_backing == null)
        {
            index = HasCapacity ? PolicyGroupIndex(key.Namespace) : key.GetHashCode() & (_groups.Length - 1);
            prepared = default;
            return default;
        }

        var lookup = new CacheLookupKey(key.Namespace, key.Key);
        var encoded = new KeyedSlotIndex<T>.EncodedKey(in lookup, scratch);
        var hash = MemoryStore.OwnedRecords.Hash(_backing, encoded.Bytes);
        index = HasCapacity ? PolicyGroupIndex(key.Namespace) : MemoryStore.OwnedRecords.GroupFor(_backing, hash);
        prepared = new PreparedAcorinKey(encoded.Bytes, hash, null);
        return encoded;
    }

    private bool TryRead(SlotKey key, bool live, CancellationToken cancellationToken, out CacheEntryRead<T> read)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var lookup = new CacheLookupKey(key.Namespace, key.Key);
        var hash = _backing == null ? key.GetHashCode() : 0;
        return TryRead(in lookup, hash, HasCapacity ? PolicyGroup(key.Namespace) : null, live, out read);
    }

    private bool TryRead(in CacheLookupKey lookup, int textHash, Group<T>? policyGroup, bool live, out CacheEntryRead<T> read, ReadBuffer? destination = null)
    {
        if (_backing == null)
            return (policyGroup ?? _groups[textHash & (_groups.Length - 1)]).Reader.TryRead(in lookup, textHash, live, out read);

        using var encoded = new KeyedSlotIndex<T>.EncodedKey(in lookup, stackalloc byte[256]);
        var hash = MemoryStore.OwnedRecords.Hash(_backing, encoded.Bytes);
        var group = policyGroup ?? _groups[MemoryStore.OwnedRecords.GroupFor(_backing, hash)];
        var prepared = new PreparedAcorinKey(encoded.Bytes, hash, destination);
        return group.Reader.TryRead(in lookup, textHash, live, out read, in prepared);
    }

    private static class Snapshots
    {
        internal static async IAsyncEnumerable<(SlotKey Key, SlotEntry<T> Entry)> LiveEntriesAsync(Group<T>[] groups, [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            foreach (var group in groups)
            {
                if (group.IsEmpty)
                    continue;

                await foreach (var entry in group.Snapshot.EnumerateLiveAsync(cancellationToken).ConfigureAwait(false))
                    yield return entry;
            }
        }

        internal static async IAsyncEnumerable<SlotKey> LiveKeysAsync(Group<T>[] groups, [EnumeratorCancellation] CancellationToken cancellationToken, bool includeExpired = false)
        {
            foreach (var group in groups)
            {
                if (group.IsEmpty)
                    continue;

                await foreach (var key in group.Snapshot.EnumerateLiveKeysAsync(cancellationToken, includeExpired).ConfigureAwait(false))
                    yield return key;
            }
        }
    }

    private sealed class GroupIndexes : IDisposable
    {
        private readonly Group<T>[] _groups;

        internal GroupIndexes(Group<T>[] groups)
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
