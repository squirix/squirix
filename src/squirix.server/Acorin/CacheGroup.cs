using System;
using System.Collections.Generic;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Utils;

namespace Squirix.Server.Acorin;

/// <summary>Owns one group's cache entries, expiration and eviction state.</summary>
/// <typeparam name="T">The stored value type.</typeparam>
/// <remarks>
/// The group lock protects the slots, eviction scopes and deadlines assigned to this group.
/// A live read records access on the observed node. LRU publishes a timestamp, and LFU unlinks the first hit from the frequency-one
/// candidates under the scope's own gate. Raw reads and snapshot enumeration do not affect policy order.
/// Each namespace and original owner has its own index. Committed-record caches only apply removals selected by the leader.
/// </remarks>
[ThreadSafe]
internal sealed partial class CacheGroup<T> : ILocalCacheStats, ILocalCacheSnapshotReader<T>
{
    private readonly DeadlineIndex _deadlines;
    private readonly CacheEviction<T> _eviction;
    private readonly CacheExpiryAuthority _expiry;
    private readonly Footprint? _footprint;
    private readonly Lock _lock;
    private readonly SlotStore<T> _store;
    private readonly TimeProvider _timeProvider;

    /// <summary>Initializes a new instance of the <see cref="CacheGroup{T}" /> class.</summary>
    /// <param name="timeProvider">The node clock.</param>
    /// <param name="estimator">Estimates the bytes of each stored entry, or <see langword="null" /> to disable memory accounting.</param>
    /// <param name="eviction">The eviction options; unbounded LRU when <see langword="null" />.</param>
    /// <param name="expiry">
    /// Who decides expiry. <see cref="CacheExpiryAuthority.LocalClock" /> treats an entry past its deadline as absent;
    /// <see cref="CacheExpiryAuthority.CommittedRecords" /> keeps it present until a committed record removes it.
    /// </param>
    /// <param name="groupForKey">Original replication owner of a key for bounded caches.</param>
    /// <param name="synchronization">The shared admission budget and optional physical group lock.</param>
    /// <param name="storage">Optional Acorin backing store and whether to maintain the handoff indexes.</param>
    internal CacheGroup(
        TimeProvider timeProvider,
        ICacheEntrySizeEstimator<T>? estimator,
        EvictionOptions eviction,
        CacheExpiryAuthority expiry,
        Func<CacheKey, string>? groupForKey,
        (MemoryBudget? Budget, Lock? Gate) synchronization,
        (PayloadStore? Payloads, bool IndexRedisSlots) storage)
    {
        var (payloads, indexRedisSlots) = storage;
        _timeProvider = timeProvider;
        _lock = synchronization.Gate ?? new Lock();
        _store = new SlotStore<T>(payloads, _lock, timeProvider, false, indexRedisSlots);
        if (estimator != null)
            _footprint = new Footprint(estimator, synchronization.Budget);
        _eviction = new CacheEviction<T>(eviction, expiry, groupForKey, _store);
        _expiry = expiry;
        _deadlines = new DeadlineIndex(this);
        Reader = new CacheReader(this);
    }

    int ILocalCacheStats.EntryCount
    {
        get
        {
            lock (_lock)
                return _store.Count;
        }
    }

    long ILocalCacheStats.EstimatedBytes => _footprint?.Read() ?? 0;

    /// <summary>Gets the keys past their deadline that no committed record removed yet, read from the deadline index.</summary>
    internal ILocalCacheExpiredKeys ExpiredKeys => _deadlines;

    internal ILocalCacheSnapshotReader<T> Snapshot => this;

    internal bool IsEmpty
    {
        get
        {
            lock (_lock)
                return _store.Count == 0;
        }
    }

    internal CacheReader Reader { get; }

    internal KeyedSlotIndex<T>? Keyed => _store.Keyed;

    private DateTime UtcNow => _timeProvider.GetUtcNow().UtcDateTime;

    async IAsyncEnumerable<(CacheKey Key, NodeCacheEntry<T> Entry)> ILocalCacheSnapshotReader<T>.EnumerateLiveAsync([EnumeratorCancellation] CancellationToken cancellationToken)
    {
        const int yieldEvery = 256;

        // Snapshot the key set under the lock, then look up one key at a time, without the lock unless
        // a writer gets in the way. This never holds _lock across a `yield return` or an `await`, and the
        // lookup deliberately does not touch eviction order or frequency, nor remove an expired entry: a
        // snapshot read must not reorder LRU, inflate LFU counts or change the store for entries it merely enumerates.
        CacheKey[] keys;
        lock (_lock)
            keys = _store.CopyKeysLocked();

        var produced = 0;
        foreach (var key in keys)
        {
            cancellationToken.ThrowIfCancellationRequested();

            if (!Reader.TryRead(key, false, out var read) || IsExpired(read.ExpiresUtc))
                continue;

            yield return (key, read.ToEntry());
            produced++;
            if (produced % yieldEvery == 0)
                await Task.Yield();
        }
    }

    async IAsyncEnumerable<CacheKey> ILocalCacheSnapshotReader<T>.EnumerateLiveKeysAsync([EnumeratorCancellation] CancellationToken cancellationToken)
    {
        const int yieldEvery = 256;
        CacheKey[] keys;
        lock (_lock)
            keys = _store.CopyKeysLocked();

        var produced = 0;
        foreach (var key in keys)
        {
            cancellationToken.ThrowIfCancellationRequested();

            if (!Reader.IsLiveKey(key))
                continue;

            yield return key;
            produced++;
            if (produced % yieldEvery == 0)
                await Task.Yield();
        }
    }

    internal bool Remove(CacheKey key, CancellationToken cancellationToken, scoped in PreparedAcorinKey prepared)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (_lock)
            return RemoveLocked(key, in prepared);
    }

    internal bool RemoveExpiration(CacheKey key, CancellationToken cancellationToken, scoped in PreparedAcorinKey prepared)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (_lock)
        {
            using var accounting = _footprint?.Track();
            _store.AdvanceGrowthLocked();
            if (!TryGetLiveLocked(key, out var node, in prepared))
                return false;

            var previous = node.ExpiresUtc;
            if (previous != null)
            {
                _footprint?.ResizeForDeadline(this, key, in node, null);
                node.WriteExpiresUtc(null);
                _deadlines.MovedLocked(in node, previous);
            }

            node.RecordAccess();
            return previous != null;
        }
    }

    internal bool Touch(CacheKey key, TimeSpan expiration, CancellationToken cancellationToken, scoped in PreparedAcorinKey prepared)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (_lock)
        {
            using var accounting = _footprint?.Track();
            _store.AdvanceGrowthLocked();
            if (!TryGetLiveLocked(key, out var node, in prepared))
                return false;

            var expiresUtc = UtcNow.SaturatedAdd(expiration);
            var previous = node.ExpiresUtc;
            if (previous == null)
                _footprint?.ResizeForDeadline(this, key, in node, expiresUtc);

            node.WriteExpiresUtc(expiresUtc);
            _deadlines.MovedLocked(in node, previous);
            node.RecordAccess();
            return true;
        }
    }

    internal bool Update(CacheKey key, T? value, CancellationToken cancellationToken, scoped in PreparedAcorinKey prepared)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var measuredValue = _footprint?.MeasureValue(value) ?? 0;
        lock (_lock)
        {
            using var accounting = _footprint?.Track();
            _store.AdvanceGrowthLocked();
            if (!TryGetLiveLocked(key, out var node, in prepared))
                return false;

            var bytes = _footprint?.Estimate(key, new NodeCacheEntry<T>(value, node.Version, node.ExpiresUtc, tags: node.Tags), measuredValue) ?? 0;
            _footprint?.CheckAdmission(bytes, in node);
            var keyed = _store.Keyed;
            var retiredRevision = 0L;
            var stored = keyed == null ? value : keyed.PrepareValue(in node, key, value, false, out retiredRevision, in prepared);
            node.WriteValue(key, stored);
            keyed?.CompleteWrite(in node, key, stored, retiredRevision);
            _footprint?.Resize(in node, bytes);
            node.RecordAccess();
            return true;
        }
    }

    /// <summary>Checks whether an observed live entry already covers the owner's current sliding deadline.</summary>
    /// <param name="entry">The immutable entry observed by the read path.</param>
    /// <returns>Whether the access can return without renewing an unexpired entry.</returns>
    internal bool CanReadWithoutRenewal(NodeCacheEntry<T> entry)
    {
        var (_, renewTo, expired) = DistributedCacheAccess.Decide(entry, UtcNow);
        return !expired && renewTo == null;
    }

    /// <summary>Observes and renews an adapter value under the same lock as local writes and removals.</summary>
    /// <param name="key">The adapter key.</param>
    /// <param name="refresh">Whether to omit the value from the result.</param>
    /// <param name="cancellationToken">Cancellation token before taking the cache lock.</param>
    /// <returns>The observed payload when requested and present.</returns>
    /// <param name="prepared">The encoded key and hash for this operation.</param>
    internal ReadOnlyMemory<byte>? AccessDistributed(CacheKey key, bool refresh, CancellationToken cancellationToken, scoped in PreparedAcorinKey prepared)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (_lock)
        {
            if (!TryGetLiveLocked(key, out var node, in prepared))
                return null;

            var (payload, renewTo, expired) = DistributedCacheAccess.Decide(
                new NodeCacheEntry<T>(Reader.ReadValueLocked(in node, in prepared), expiresUtc: node.ExpiresUtc),
                UtcNow);
            if (expired)
            {
                _ = RemoveLocked(key, in prepared);
                return null;
            }

            if (renewTo is { } deadline)
            {
                _store.AdvanceGrowthLocked();
                var previous = node.ExpiresUtc;
                node.WriteExpiresUtc(deadline);
                _deadlines.MovedLocked(in node, previous);
            }

            node.RecordAccess();
            return refresh ? null : payload;
        }
    }

    internal CacheKey? SelectCapacityVictim(CacheKey key)
    {
        lock (_lock)
            return _eviction.SelectCapacityVictimLocked(key);
    }

    internal (CacheKey Key, long Stamp)? SelectPressureVictim(string group)
    {
        lock (_lock)
            return _eviction.SelectPressureVictimLocked(group);
    }

    internal bool Upsert(
        CacheKey key,
        NodeCacheEntry<T> entry,
        int? encodedLength,
        (WriteKind Kind, CacheKey? Victim) write,
        scoped in PreparedAcorinKey prepared,
        CancellationToken cancellationToken,
        out bool retrySafe)
    {
        retrySafe = false;
        cancellationToken.ThrowIfCancellationRequested();
        var (writeKind, victim) = write;
        var normalized = WritePreparation.Prepare(entry, _timeProvider);
        var bytes = _footprint?.EstimateInsert(key, normalized, encodedLength);

        var insertOnly = writeKind is WriteKind.TryAdd or WriteKind.JournaledTryAdd;
        lock (_lock)
        {
            using var accounting = _footprint?.Track();
            _store.AdvanceGrowthLocked();
            var hash = key.GetHashCode();
            _ = _store.TryGetLocked(key, hash, out var node, in prepared);
            if (WritePreparation.ConditionFailed(this, writeKind, in node))
                return false;

            if (writeKind != WriteKind.Recovery)
                _footprint?.CheckAdmission(bytes.GetValueOrDefault(), in node, insertOnly);

            if (insertOnly && node.Exists)
            {
                _store.RemoveLocked(in node, in prepared);
                UntrackLocked(in node);
                node = default;
            }
            else
            {
                retrySafe = writeKind is WriteKind.Set or WriteKind.TryAdd or WriteKind.TryReplace;
            }

            if (!node.Exists)
            {
                WritePreparation.Insert(this, (key, hash), normalized, bytes, writeKind, victim, in prepared);

                return true;
            }

            var previous = node.ExpiresUtc;
            var recovering = writeKind == WriteKind.Recovery;
            node.PrepareWrite(normalized.Version, normalized.ExpiresUtc, normalized.Tags);
            var keyed = _store.Keyed;
            var retiredRevision = 0L;
            var stored = keyed == null ? normalized.Value : keyed.PrepareValue(in node, key, normalized.Value, recovering, out retiredRevision, in prepared);
            node.Write(key, stored, normalized.Version, normalized.ExpiresUtc, normalized.Tags);
            keyed?.CompleteWrite(in node, key, stored, retiredRevision);
            _footprint?.Resize(in node, bytes.GetValueOrDefault());
            _deadlines.MovedLocked(in node, previous);
            node.RecordAccess();
            return writeKind == WriteKind.TryReplace;
        }
    }

    /// <summary>Tells whether this node treats an entry as gone because its deadline passed on the node clock.</summary>
    /// <param name="expiresUtc">The deadline of the stored entry, or <see langword="null" /> for none.</param>
    /// <returns><see langword="false" /> under <see cref="CacheExpiryAuthority.CommittedRecords" />, where only a committed record removes an entry.</returns>
    private bool IsExpired(DateTime? expiresUtc) => _expiry == CacheExpiryAuthority.LocalClock && expiresUtc is { } expires && expires <= UtcNow;

    private bool RemoveLocked(CacheKey key, scoped in PreparedAcorinKey prepared)
    {
        _store.AdvanceGrowthLocked();
        var link = _store.FindLinkLocked(key, key.GetHashCode(), 0, out var node, in prepared);
        if (!node.Exists)
            return false;

        var expired = IsExpired(node.ExpiresUtc);
        _store.UnlinkLocked(link, in node, in prepared);
        UntrackLocked(in node);
        return !expired;
    }

    private bool TryGetLiveLocked(CacheKey key, out CacheSlot<T> node, scoped in PreparedAcorinKey prepared) =>
        _store.TryGetLocked(key, key.GetHashCode(), out node, in prepared) && Reader.CheckLiveLocked(ref node, false, in prepared);

    /// <summary>Releases an entry that left the store: its recorded bytes leave the total, it leaves the eviction order, and it drops its value and tags.</summary>
    /// <param name="node">The entry already removed from the store.</param>
    private void UntrackLocked(in CacheSlot<T> node)
    {
        _footprint?.Release(in node);

        if (node.Policy is { } bounded)
            _eviction.Remove(in node, bounded);

        node.MarkRemoved();
        _deadlines.CompactLocked();
    }

    [Immutable]
    internal sealed class CacheReader
    {
        private readonly CacheGroup<T> _owner;

        internal CacheReader(CacheGroup<T> owner)
        {
            _owner = owner;
        }

        /// <summary>Reads the entry of a key, without the cache lock unless a writer gets in the way or the read must change the cache.</summary>
        /// <param name="key">The key to read.</param>
        /// <param name="live">
        /// <see langword="true" /> to read only a live entry, which counts as an access for the eviction policy and removes an entry past its deadline;
        /// <see langword="false" /> to read the stored entry, past its deadline or not, without changing the cache.
        /// </param>
        /// <param name="read">The fields of the entry.</param>
        /// <returns><see langword="true" /> when the key holds an entry to return.</returns>
        /// <remarks>Policy tracking uses the observed node. Reinserting the same key creates a different node.</remarks>
        internal bool TryRead(CacheKey key, bool live, out CacheEntryRead<T> read) => TryRead(
            new CacheLookupKey(key.Namespace, key.Key),
            _owner._store.Keyed == null ? key.GetHashCode() : 0,
            live,
            out read);

        internal bool TryRead(in CacheLookupKey key, int hash, bool live, out CacheEntryRead<T> read, scoped in PreparedAcorinKey prepared = default)
        {
            var outcome = _owner._store.Read(in key, hash, out read, out var observed, in prepared);
            if (outcome == CacheReadOutcome.Absent)
                return false;

            if (outcome != CacheReadOutcome.Present || (live && _owner.IsExpired(read.ExpiresUtc)))
                return TryReadWithLock(in key, hash, live, out read, in prepared);

            if (live && _owner._eviction.Enabled)
                observed.RecordAccess();
            return true;
        }

        internal T? ReadValueLocked(in CacheSlot<T> node, scoped in PreparedAcorinKey prepared = default) =>
            _owner._store.Keyed is { } keyed ? keyed.ReadValue(in node, in prepared) : node.Value;

        internal bool IsLiveKey(CacheKey key)
        {
            lock (_owner._lock)
                return _owner._store.TryGetLocked(key, out var node) && !_owner.IsExpired(node.ExpiresUtc);
        }

        internal bool CheckLiveLocked(ref CacheSlot<T> node, bool touchOrder, scoped in PreparedAcorinKey prepared)
        {
            if (_owner.IsExpired(node.ExpiresUtc))
            {
                _owner._store.RemoveLocked(in node, in prepared);
                _owner.UntrackLocked(in node);
                node = default;
                return false;
            }

            if (touchOrder)
                node.RecordAccess();

            return true;
        }

        private bool TryReadWithLock(in CacheLookupKey key, int hash, bool live, out CacheEntryRead<T> read, scoped in PreparedAcorinKey prepared)
        {
            lock (_owner._lock)
            {
                if (_owner._store.TryGetLocked(in key, hash, out var node, in prepared) && (!live || CheckLiveLocked(ref node, true, in prepared)))
                {
                    var stored = node.ReadLocked();
                    read = stored with { Value = ReadValueLocked(in node, in prepared) };
                    return true;
                }
            }

            read = default;
            return false;
        }
    }

    /// <summary>The deadline index: a heap of deadlines, earliest first, apart from skipped keys, with one canonical item per entry, at or before its deadline.</summary>
    /// <remarks>
    /// Under <see cref="CacheExpiryAuthority.CommittedRecords" /> an entry past its deadline stays until a committed record removes it, so the
    /// index only lists it. Under <see cref="CacheExpiryAuthority.LocalClock" /> the local expiry sweep removes it. The heap is lazy: the item of
    /// an entry, canonical when its generation equals <see cref="CacheSlot{T}.IndexedGeneration" />, is pushed when the entry is stored and when its deadline appears
    /// or moves before that, never when it moves later. When an item reaches the top, it is dropped when its entry left the store, was replaced or
    /// has another canonical item; it is dropped when the entry lost its deadline; it is put back with the later deadline of its entry; otherwise
    /// the entry is due. An oversized heap is drained incrementally into a new heap on writes and removals. Both heaps remain ordered by their original priorities.
    /// Every member but <see cref="ListExpired" /> and <see cref="RemoveExpired" /> runs under the cache lock.
    /// </remarks>
    [ThreadSafe]
    internal sealed class DeadlineIndex : ILocalCacheExpiredKeys
    {
        private const int RemoveBatchSize = 1024;

        private const int CompactionBatchSize = 8;

        private readonly CacheGroup<T> _owner;
        private PriorityQueue<Deadline, long> _heap = new();
        private PriorityQueue<Deadline, long>? _draining;

        internal DeadlineIndex(CacheGroup<T> owner)
        {
            _owner = owner;
        }

        /// <inheritdoc />
        /// <remarks>
        /// Pops the heap while its top is due, at most four items per key asked for, so the work under the cache lock and the allocations follow
        /// the expired entries, not the stored ones. A stale item is dropped, and one whose entry has a later deadline is put back with it; both
        /// count toward the four. Every current item is pushed back, listed or not, since only a
        /// committed record removes its entry. A listed item keeps its place. A skipped one goes behind every item due before this call, so
        /// keys the caller skips, such as those of a group whose leader is away, cannot hold back the keys it can expire.
        /// </remarks>
        public IReadOnlyList<CacheKey> ListExpired(DateTime nowUtc, int max, Func<CacheKey, bool> include)
        {
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(max);
            ArgumentNullException.ThrowIfNull(include);
            if (_owner._expiry != CacheExpiryAuthority.CommittedRecords)
                return [];

            lock (_owner._lock)
                return ListDue([_owner], nowUtc.Ticks, max, include);
        }

        /// <inheritdoc />
        /// <remarks>Pops the due items in batches of <see cref="RemoveBatchSize" /> per cache lock hold, so a large backlog cannot stall writers.</remarks>
        public int RemoveExpired()
        {
            if (_owner._expiry != CacheExpiryAuthority.LocalClock)
                return 0;

            var removed = 0;
            int examined;
            do
            {
                lock (_owner._lock)
                {
                    (examined, var batchRemoved) = RemoveDueLocked(_owner.UtcNow.Ticks, RemoveBatchSize);
                    removed += batchRemoved;
                }
            }
            while (examined == RemoveBatchSize);

            return removed;
        }

        internal static IReadOnlyList<CacheKey> ListAcrossGroups(CacheGroup<T>[] groups, DateTime nowUtc, int max, Func<CacheKey, bool> include)
        {
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(max);
            ArgumentNullException.ThrowIfNull(include);
            if (groups[0]._expiry != CacheExpiryAuthority.CommittedRecords)
                return [];

            return ListDue(groups, nowUtc.Ticks, max, include);
        }

        /// <summary>Records the deadline just set on a stored entry only when it appeared or moved earlier: a later deadline needs no new item.</summary>
        /// <param name="node">The entry, carrying its new deadline.</param>
        /// <param name="previous">The deadline the entry had before, or <see langword="null" /> for none.</param>
        internal void MovedLocked(in CacheSlot<T> node, DateTime? previous)
        {
            var expiresUtc = node.ExpiresUtc;
            if (previous == expiresUtc)
                return;

            // Until a deadline diverges, the previous entry deadline is also the date in the heap.
            var saved = _owner._store.DeferredDeadline(node.Slot);
            var scheduled = saved ?? previous?.Ticks;
            if (expiresUtc is { } moved && (scheduled == null || moved.Ticks < scheduled))
                RecordLocked(in node);
            else if (saved == null && scheduled != null)
                _owner._store.SetDeferredDeadline(node.Slot, scheduled);
        }

        /// <summary>Records the current deadline and advances compaction under the cache lock.</summary>
        /// <param name="node">The stored entry.</param>
        internal void RecordLocked(in CacheSlot<T> node)
        {
            if (node.ExpiresUtc is not { } deadline)
                return;
            Index(in node, deadline.Ticks);
            CompactLocked();
        }

        /// <summary>Reclaims an oversized deadline heap a bounded number of records at a time under the write lock.</summary>
        internal void CompactLocked()
        {
            if (_heap.Capacity == 0 && _draining == null)
                return;

            var live = _owner._store.Count;
            if (live == 0)
            {
                _draining = null;
                _heap = new PriorityQueue<Deadline, long>();
                return;
            }

            var source = _draining;
            if (source == null)
            {
                if (_heap.Capacity <= (2L * live) + RemoveBatchSize)
                    return;
                source = _heap;
                _heap = new PriorityQueue<Deadline, long>();
                _draining = source;
            }

            for (var i = 0; i < CompactionBatchSize && source.TryDequeue(out var item, out var priority); i++)
            {
                var slot = _owner._store.ResolveSlotLocked(item.Slot, item.Identity);
                if (slot.Exists && slot.IndexedGeneration == item.Generation)
                    _heap.Enqueue(item, priority);
            }

            if (source.Count == 0)
                _draining = null;
        }

        /// <summary>Lists the due keys the caller includes and pushes every due item that is still current back, as <see cref="ListExpired" /> tells.</summary>
        /// <param name="groups">The cache groups to inspect.</param>
        /// <param name="nowTicks">The current time, in UTC ticks.</param>
        /// <param name="max">The most keys to list.</param>
        /// <param name="include">Tells whether the caller can expire a key.</param>
        /// <returns>The keys listed.</returns>
        private static List<CacheKey> ListDue(CacheGroup<T>[] groups, long nowTicks, int max, Func<CacheKey, bool> include)
        {
            var budget = Math.Min(max, int.MaxValue / 4) * 4;
            var listed = new List<CacheKey>();
            List<(DeadlineIndex Index, Deadline Item, long Priority)>? due = null;
            var heads = new PriorityQueue<DeadlineIndex, long>(groups.Length);
            foreach (var group in groups)
                EnqueueHead(group._deadlines, heads, nowTicks);

            try
            {
                for (var popped = 0; popped < budget && listed.Count < max && heads.TryDequeue(out var index, out _); popped++)
                    index.CollectOne(heads, nowTicks, include, listed, ref due);
            }
            finally
            {
                Requeue(due);
            }

            return listed;
        }

        private static void EnqueueHead(DeadlineIndex index, PriorityQueue<DeadlineIndex, long> heads, long nowTicks)
        {
            lock (index._owner._lock)
            {
                if (index.TryPeek(out var priority) && priority <= nowTicks)
                    heads.Enqueue(index, priority);
            }
        }

        private static void Requeue(List<(DeadlineIndex Index, Deadline Item, long Priority)>? due)
        {
            if (due == null)
                return;
            foreach (var (index, item, priority) in CollectionsMarshal.AsSpan(due))
            {
                lock (index._owner._lock)
                    index._heap.Enqueue(item, priority);
            }
        }

        private void CollectOne(
            PriorityQueue<DeadlineIndex, long> heads,
            long nowTicks,
            Func<CacheKey, bool> include,
            List<CacheKey> listed,
            ref List<(DeadlineIndex Index, Deadline Item, long Priority)>? due)
        {
            lock (_owner._lock)
            {
                if (TryPopDue(nowTicks, out var item, out var priority) && TryResolve(in item, out var node))
                {
                    var key = node.Key;
                    (due ??= []).Add((this, item, priority));
                    if (include(key))
                        listed.Add(key);
                    else
                        due[^1] = (this, item, nowTicks);
                }

                if (TryPeek(out var next) && next <= nowTicks)
                    heads.Enqueue(this, next);
            }
        }

        private bool TryPopDue(long nowTicks, out Deadline item, out long priority)
        {
            var heap = _heap;
            if (_draining is { } source && source.TryPeek(out _, out var oldPriority) && (!heap.TryPeek(out _, out var newPriority) || oldPriority < newPriority))
                heap = source;

            if (!heap.TryPeek(out item, out priority) || priority > nowTicks)
                return false;
            _ = heap.Dequeue();
            if (heap.Count == 0 && heap == _draining)
                _draining = null;
            return true;
        }

        /// <summary>Pushes the canonical item of an entry, which makes every other item of the entry stale.</summary>
        /// <param name="node">The entry.</param>
        /// <param name="ticks">The deadline of the item, in UTC ticks.</param>
        private void Index(in CacheSlot<T> node, long ticks)
        {
            _owner._store.SetDeferredDeadline(node.Slot, null);
            node.IndexedGeneration++;
            _heap.Enqueue(new Deadline(node.Identity, ticks, node.Slot, node.IndexedGeneration), ticks);
        }

        /// <summary>Tells what a popped item stands for, putting it back when its entry has a later deadline.</summary>
        /// <param name="item">The item popped.</param>
        /// <param name="node">The current occupant when the item is due.</param>
        /// <returns>
        /// <see langword="true" /> when the item names a stored entry with the deadline it recorded; <see langword="false" /> when it was dropped as
        /// stale or put back with the later deadline of its entry.
        /// </returns>
        private bool TryResolve(in Deadline item, out CacheSlot<T> node)
        {
            node = _owner._store.ResolveSlotLocked(item.Slot, item.Identity);
            if (!node.Exists || node.IndexedGeneration != item.Generation)
                return false;

            if (node.ExpiresUtc is not { } expires)
            {
                _owner._store.SetDeferredDeadline(node.Slot, null);
                node.IndexedGeneration++;
                return false;
            }

            if (expires.Ticks <= item.Ticks)
                return true;

            Index(in node, expires.Ticks);
            return false;
        }

        /// <summary>Removes the entries whose deadline passed, examining at most a batch of heap items.</summary>
        /// <param name="nowTicks">The current time, in UTC ticks.</param>
        /// <param name="max">The most heap items to examine.</param>
        /// <returns>The number of heap items examined and the number of entries removed.</returns>
        private (int Examined, int Removed) RemoveDueLocked(long nowTicks, int max)
        {
            var examined = 0;
            var removed = 0;
            while (examined < max && TryPopDue(nowTicks, out var item, out _))
            {
                examined++;
                if (!TryResolve(in item, out var node))
                    continue;

                _owner._store.RemoveLocked(in node);
                _owner.UntrackLocked(in node);
                removed++;
            }

            return (examined, removed);
        }

        private bool TryPeek(out long priority)
        {
            var current = _heap.TryPeek(out _, out priority);
            if (_draining is not { } source || !source.TryPeek(out _, out var older))
                return current;
            priority = current ? Math.Min(priority, older) : older;
            return true;
        }

        /// <summary>An item of the heap: the entry a deadline was recorded for, and the deadline then.</summary>
        /// <param name="Identity">Identity allocated once per insertion across all pages in this store.</param>
        /// <param name="Ticks">The deadline recorded, in UTC ticks; a later deadline on the entry moves the item.</param>
        /// <param name="Slot">Logical slot number. A stale deadline must not keep its former page alive.</param>
        /// <param name="Generation">The generation of the entry when the item was pushed; the item is stale unless it equals <see cref="CacheSlot{T}.IndexedGeneration" />.</param>
        [Immutable]
        [StructLayout(LayoutKind.Auto)]
        private readonly record struct Deadline(long Identity, long Ticks, int Slot, int Generation);
    }

    private static class WritePreparation
    {
        internal static void Insert(
            CacheGroup<T> owner,
            (CacheKey Key, int Hash) target,
            NodeCacheEntry<T> entry,
            long? bytes,
            WriteKind kind,
            CacheKey? victim,
            scoped in PreparedAcorinKey prepared)
        {
            EvictionNode<T>? planned = null;
            if (owner._eviction.Enabled && !owner._eviction.TryPlanInsert(target.Key, kind >= WriteKind.JournaledSet, victim, out planned))
                return;

            var fields = new CacheEntryRead<T>(entry.Value, entry.Version, entry.ExpiresUtc, entry.Tags);
            var displaced = default(CacheSlot<T>);
            var inserted = owner._eviction.Enabled
                ? owner._eviction.Add(target, in fields, bytes, planned, out displaced, kind == WriteKind.Recovery, in prepared)
                : owner._store.AddLocked(target.Key, target.Hash, in fields, null, bytes, kind == WriteKind.Recovery, in prepared);
            owner._footprint?.Add(bytes.GetValueOrDefault());
            owner._deadlines.RecordLocked(in inserted);
            if (displaced.Exists)
                owner.UntrackLocked(in displaced);
        }

        internal static bool ConditionFailed(CacheGroup<T> cache, WriteKind kind, in CacheSlot<T> candidate) => kind switch
        {
            WriteKind.TryAdd or WriteKind.JournaledTryAdd => candidate.Exists && !cache.IsExpired(candidate.ExpiresUtc),
            WriteKind.TryReplace => !candidate.Exists || cache.IsExpired(candidate.ExpiresUtc),
            _ => false,
        };

        internal static NodeCacheEntry<T> Prepare(NodeCacheEntry<T> entry, TimeProvider clock)
        {
            if (entry.PendingWrite is { } write)
                entry = write.Materialize<T>(clock.GetUtcNow().UtcDateTime);

            return entry is { Version: > 0, Expiration: null }
                ? entry
                : new NodeCacheEntry<T>(entry.Value, Math.Max(1, entry.Version), ResolveDeadline(entry, clock), entry.Expiration, entry.Tags);
        }

        private static DateTime? ResolveDeadline(NodeCacheEntry<T> entry, TimeProvider clock)
        {
            if (entry.Expiration is not { } ttl)
                return entry.ExpiresUtc;
            var relative = clock.GetUtcNow().UtcDateTime.SaturatedAdd(ttl);
            return entry.ExpiresUtc is { } absolute && absolute <= relative ? absolute : relative;
        }
    }

    /// <summary>The recorded bytes of the stored entries and their running total.</summary>
    /// <remarks>
    /// <see cref="Resize" /> and <see cref="Release" /> run only under the cache lock, so the total always equals the sum of
    /// <see cref="CacheSlot{T}.Bytes" /> over the stored entries; <see cref="Read" /> needs no lock. Update measures its value before the lock and
    /// combines the measurement with the entry metadata under it. Deadline changes reuse the stored estimate when only the deadline share changes.
    /// </remarks>
    [ThreadSafe]
    private sealed class Footprint
    {
        private readonly MemoryBudget? _budget;
        private readonly ICacheEntrySizeEstimator<T> _estimator;
        private readonly CacheEntrySizeEstimator<T>? _builtInEstimator;
        private bool _tracking;
        private long _total;
        private long _reserved;

        internal Footprint(ICacheEntrySizeEstimator<T> estimator, MemoryBudget? budget)
        {
            _estimator = estimator;
            _builtInEstimator = estimator as CacheEntrySizeEstimator<T>;
            _budget = budget;
        }

        internal static long EstimateInsert(CacheKey key, NodeCacheEntry<T> entry, int? knownEncodedLength, CacheEntrySizeEstimator<T> estimator) =>
            knownEncodedLength is { } length && entry.Expiration == null
                ? estimator.EstimateBytesForEncodedLength(key, entry, length)
                : estimator.EstimateBytes(key, entry, false);

        internal static long EstimateInsert(CacheKey key, NodeCacheEntry<T> entry, int? knownEncodedLength, ICacheEntrySizeEstimator<T> estimator) =>
            knownEncodedLength is { } length && entry.Expiration == null
                ? estimator.EstimateBytesForEncodedLength(key, entry, length)
                : estimator.EstimateBytes(key, entry, false);

        internal long Estimate(CacheKey key, NodeCacheEntry<T> entry, long measuredValue) =>
            _builtInEstimator is { } builtIn
                ? builtIn.EstimateBytesForMeasuredValue(key, entry, measuredValue)
                : _estimator.EstimateBytesForMeasuredValue(key, entry, measuredValue);

        internal long MeasureValue(T? value) =>
            _builtInEstimator is { } builtIn ? builtIn.MeasureValue(value) : _estimator.MeasureValue(value);

        /// <summary>Estimates an entry before the cache lock is taken.</summary>
        /// <param name="key">The key the entry is stored under.</param>
        /// <param name="entry">The prepared entry to store.</param>
        /// <param name="knownEncodedLength">
        /// The journal-encoded length of <paramref name="entry" />, or <see langword="null" /> to measure. It is used only for an entry without a relative
        /// expiration: resolving a relative expiration adds a deadline the length may not cover, so that entry is measured.
        /// </param>
        /// <returns>The estimated bytes.</returns>
        internal long EstimateInsert(CacheKey key, NodeCacheEntry<T> entry, int? knownEncodedLength) =>
            _builtInEstimator is { } builtIn
                ? EstimateInsert(key, entry, knownEncodedLength, builtIn)
                : EstimateInsert(key, entry, knownEncodedLength, _estimator);

        internal long Read() => Volatile.Read(ref _total);

        internal Accounting Track()
        {
            if (_budget == null)
                return default;

            _tracking = true;
            return new Accounting(this, _total);
        }

        internal void CheckAdmission(long bytes, in CacheSlot<T> node, bool isTryAdd = false)
        {
            if (_budget == null)
                return;

            var growth = bytes - (node.Exists ? node.Bytes : 0);
            if (growth <= 0)
                return;

            _budget.Reserve(growth, isTryAdd);
            _reserved = growth;
        }

        internal void Release(in CacheSlot<T> node) => Add(-node.Bytes);

        internal void Add(long bytes)
        {
            Volatile.Write(ref _total, _total + bytes);
            if (!_tracking)
                _budget?.Change(bytes);
        }

        internal void ResizeForDeadline(CacheGroup<T> owner, CacheKey key, in CacheSlot<T> node, DateTime? expiresUtc)
        {
            long bytes;
            if (_builtInEstimator != null)
            {
                var deadlineGrowth = expiresUtc != null ? CacheEntryDeadlineSize.IndexBytes : -CacheEntryDeadlineSize.IndexBytes;
                bytes = node.Bytes + deadlineGrowth;
            }
            else
            {
                bytes = _estimator.EstimateBytes(key, new NodeCacheEntry<T>(owner.Reader.ReadValueLocked(in node), node.Version, expiresUtc, tags: node.Tags), false);
            }

            CheckAdmission(bytes, in node);
            Resize(in node, bytes);
        }

        internal void Resize(in CacheSlot<T> node, long bytes)
        {
            var previous = node.Bytes;
            node.Bytes = bytes;
            Add(bytes - previous);
        }

        internal readonly struct Accounting : IDisposable
        {
            private readonly Footprint? _owner;
            private readonly long _before;

            internal Accounting(Footprint owner, long before)
            {
                _owner = owner;
                _before = before;
            }

            public void Dispose()
            {
                if (_owner == null)
                    return;

                _owner._budget!.Change(_owner._total - _before - _owner._reserved);
                _owner._reserved = 0;
                _owner._tracking = false;
            }
        }
    }
}
