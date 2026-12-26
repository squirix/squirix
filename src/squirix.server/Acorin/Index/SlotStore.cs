using System;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Numerics;
using System.Threading;
using Squirix.Server.Acorin.Cache;
using Squirix.Server.Acorin.Disk;
using Squirix.Server.Acorin.Layout;
using Squirix.Server.Acorin.Primitives;
using Squirix.Transport.Wire.Primitives;

namespace Squirix.Server.Acorin.Index;

/// <summary>The nodes by key: an open-addressed hash table that writers change under the cache lock and readers search without it.</summary>
/// <typeparam name="T">The stored value type.</typeparam>
/// <remarks>
///     <para>
///     A hit follows bucket → stable slot → occupant. Zero terminates a probe and a negative bucket marks a deletion.
///     Migration moves slot numbers between indexes; it never moves an occupant.
///     Readers retry under the lock when a miss overlaps removal or migration. A hit also validates the occupant lifetime.
///     </para>
///     <para>
///     An insert-only write that replaces an entry past its deadline removes the old node and adds a new one in one lock hold, so a non-live
///     read that found the removed node and missed the added one reports the key absent.
///     </para>
/// </remarks>
internal sealed class SlotStore<T>
{
    /// <summary>
    /// The multiplier of Fibonacci hashing, 2^32 divided by the golden ratio (0x9E3779B9) as a signed number, which spreads the hash bits into the
    /// top bits a bucket index takes.
    /// </summary>
    private const int FibonacciMultiplier = -0x61C88647;

    /// <summary>The share of buckets kept free, as a right shift of the bucket count: a quarter, so the store grows at three nodes per four buckets.</summary>
    private const int FreeBucketShift = 2;

    private const int HashBits = 32;
    private const int InitialBucketCount = 16;

    private const long MaximumBuckets = 1L << 31;
    private const int TransferBudget = 8;
    private readonly SlotDirectory<T> _slots = new();
    private int _cursor;
    private BucketTable? _previous;
    private BucketTable _table = new(InitialBucketCount);
    private long _topologyVersion;

    internal SlotStore(PayloadStore? payloads, Lock writeLock, TimeProvider timeProvider, bool attachIndex = true, bool indexRedisSlots = false)
    {
        if (indexRedisSlots)
            Inventory = new KeyInventory();

        if (payloads != null)
            Keyed = new KeyedSlotIndex<T>(payloads, _slots, writeLock, timeProvider, attachIndex) { MeasureBacking = indexRedisSlots };
    }

    /// <summary>Gets the number of published nodes under the group lock.</summary>
    internal int Count { get; private set; }

    internal KeyInventory? Inventory { get; }

    internal KeyedSlotIndex<T>? Keyed { get; }

    internal int PageCount => _slots.PageCount;

    /// <summary>Links a node whose key is not stored; call under the cache lock.</summary>
    /// <param name="key">The key.</param>
    /// <param name="hash">The hash used to look for the key.</param>
    /// <param name="entry">The entry to publish.</param>
    /// <param name="policy">Optional eviction metadata.</param>
    /// <param name="bytes">The charge for the new occupant, or <see langword="null" /> when memory accounting is disabled.</param>
    /// <returns>The published occupant.</returns>
    /// <param name="recovering">Whether the write replays an already committed value.</param>
    /// <param name="prepared">The encoded key and hash for this operation.</param>
    internal CacheSlot<T> AddLocked(
        SlotKey key,
        int hash,
        in CacheEntryRead<T> entry,
        EvictionNode<T>? policy,
        long? bytes,
        bool recovering = false,
        scoped in PreparedAcorinKey prepared = default)
    {
        if (Keyed != null)
            return AddKeyed(key, hash, in entry, policy, bytes, recovering, in prepared);

        var position = Inventory == null ? default : RangeKeyInventory.Position.For(key);

        if (_previous == null && _table.NeedsRebuild(Count))
        {
            var length = Count >= _table.Length / 2 && _table.Length < MaximumBuckets ? _table.Length * 2 : _table.Length;
            var grown = new BucketTable(length);
            Volatile.Write(ref _previous, _table);
            Volatile.Write(ref _table, grown);
        }

        ref var head = ref _table.InsertPosition(hash);
        var node = _slots.Add(key, hash, in entry, policy, bytes, out var slot);
        if (head == 0)
            _table.Used++;
        Inventory?.Add(in position);
        Volatile.Write(ref head, slot);
        Count++;
        return node;
    }

    /// <summary>Scans at most eight source buckets per mutation while growing, shrinking, or reclaiming deleted buckets.</summary>
    internal void AdvanceGrowthLocked()
    {
        if (Keyed != null)
            return;

        var table = _table;
        if (_previous == null && table.Length > InitialBucketCount && Count < table.Length / 4)
        {
            var smaller = new BucketTable(table.Length / 2);
            Volatile.Write(ref _previous, table);
            Volatile.Write(ref _table, smaller);
            table = smaller;
        }

        if (_previous is not { } previous)
            return;

        // An odd version makes readers retry misses until both bucket arrays agree.
        var resizing = Interlocked.Increment(ref _topologyVersion);
        try
        {
            for (var work = 0; work < TransferBudget; work++)
            {
                var source = previous.Page(_cursor);
                var index = BucketTable.Offset(_cursor);
                var slot = source?[index] ?? 0;
                if (slot > 0)
                    TransferSlot(table, source!, index, slot);

                if (_cursor + 1L == previous.Length)
                {
                    Volatile.Write(ref _previous, null);
                    _cursor = 0;
                    break;
                }

                _cursor++;
            }
        }
        finally
        {
            Volatile.Write(ref _topologyVersion, resizing + 1);
        }
    }

    /// <summary>Copies the stored keys; call under the cache lock.</summary>
    /// <returns>The keys.</returns>
    internal SlotKey[] CopyKeysLocked()
    {
        if (Count == 0)
            return [];

        var keys = new SlotKey[Count];
        var index = 0;
        var nodes = _slots.GetEnumerator();
        while (nodes.MoveNext())
            keys[index++] = nodes.Current.Key;

        return keys;
    }

    internal long? DeferredDeadline(int slot) => _slots.DeferredDeadline(slot);

    /// <summary>Finds the link to an occupant under the cache lock. Only use the link when the node exists.</summary>
    /// <param name="key">The requested key.</param>
    /// <param name="hash">Its previously computed hash.</param>
    /// <param name="identity">The exact occupant lifetime, or zero to match the key.</param>
    /// <param name="node">The occupant, or the default on a miss.</param>
    /// <returns>The bucket and table generation under the writer lock.</returns>
    /// <param name="prepared">The encoded key and hash for this operation.</param>
    internal (int Index, bool Previous) FindLinkLocked(SlotKey key, int hash, long identity, out CacheSlot<T> node, scoped in PreparedAcorinKey prepared = default)
    {
        if (Keyed != null)
        {
            _ = TryGetLocked(key, hash, out node, in prepared);
            return default;
        }

        var index = FindLink(_table, key, hash, identity, out node);
        if (!node.Exists && _previous is { } previous)
            return (FindLink(previous, key, hash, identity, out node), true);

        return (index, false);
    }

    /// <summary>Reads the stored entry of a key without the cache lock.</summary>
    /// <param name="key">The key to read.</param>
    /// <param name="hash">The hash shared by text and UTF-8 lookups.</param>
    /// <param name="read">The fields of the entry when the outcome is <see cref="CacheReadOutcome.Present" />.</param>
    /// <param name="node">The node observed by the lookup.</param>
    /// <param name="prepared">The encoded key and backing hash when the caller already prepared them.</param>
    /// <returns>Whether the key holds an entry, or <see cref="CacheReadOutcome.Unsure" /> when a writer got in the way and the caller must read under the lock.</returns>
    internal CacheReadOutcome Read(in CacheLookupKey key, int hash, out CacheEntryRead<T> read, out CacheSlot<T> node, scoped in PreparedAcorinKey prepared = default)
    {
        if (Keyed != null)
            return Keyed.Read(in key, out read, out node, in prepared);

        var outcome = Find(in key, hash, out node);
        if (node.Exists)
            return node.Read(out read);

        read = default;
        return outcome;
    }

    internal void ReleaseKeyedReservation(in CacheSlot<T> node)
    {
        var page = _slots.PageFor(node.Slot);
        var offset = SlotPageBase.OffsetOf(node.Slot);
        page.PrepareRemove(offset);
        node.MarkRemoved();
        _slots.Release(page, offset, node.Slot);
    }

    /// <summary>Unlinks the exact stored node under the cache lock.</summary>
    /// <param name="node">The stored node.</param>
    /// <exception cref="InvalidOperationException">The node has already left the store.</exception>
    /// <param name="prepared">The encoded key and hash for this operation.</param>
    internal void RemoveLocked(in CacheSlot<T> node, scoped in PreparedAcorinKey prepared = default)
    {
        if (Keyed != null)
        {
            UnlinkLocked(default, in node, in prepared);
            return;
        }

        var link = FindLinkLocked(default, node.Hash, node.Identity, out var stored);
        if (!stored.Exists)
            throw new InvalidOperationException("The node is not stored.");

        UnlinkLocked(link, in stored);
    }

    internal CacheSlot<T> ResolveSlotLocked(int slot, long identity)
    {
        var page = _slots.ReadPage(slot);
        return page != null && page.ReadIdentity(SlotPageBase.OffsetOf(slot)) == identity ? new CacheSlot<T>(page, slot, identity) : default;
    }

    internal void SetDeferredDeadline(int slot, long? ticks) => _slots.SetDeferredDeadline(slot, ticks);

    internal SlotPage<T>? StoragePage(int page, out int limit)
    {
        limit = _slots.StorageLimit(page);
        return page < _slots.PageCount && limit > 0 ? _slots.ReadPage((page << SlotPageBase.IndexBits) + 1) : null;
    }

    /// <summary>Finds the node in either generation under the cache lock.</summary>
    /// <param name="key">The requested key.</param>
    /// <param name="node">The matching stored node, if present.</param>
    /// <returns>Whether the key is stored.</returns>
    internal bool TryGetLocked(SlotKey key, out CacheSlot<T> node) => TryGetLocked(key, key.GetHashCode(), out node);

    internal bool TryGetLocked(SlotKey key, int hash, out CacheSlot<T> node, scoped in PreparedAcorinKey prepared = default) =>
        TryGetLocked(new CacheLookupKey(key.Namespace, key.Key), hash, out node, in prepared);

    internal bool TryGetLocked(in CacheLookupKey key, int hash, out CacheSlot<T> node, scoped in PreparedAcorinKey prepared = default)
    {
        if (Keyed != null)
            return Keyed.TryFind(in key, out node, in prepared);

        var unsure = false;
        node = Search(_table, in key, hash, ref unsure);
        if (!node.Exists && _previous is { } previous)
            node = Search(previous, in key, hash, ref unsure);
        return node.Exists;
    }

    /// <summary>Detaches the occupant after all potentially throwing expiry checks have completed.</summary>
    /// <param name="link">The link returned by the lookup under the same lock.</param>
    /// <param name="node">The occupant reached through the link.</param>
    /// <param name="prepared">The encoded key and hash for this operation.</param>
    internal void UnlinkLocked((int Index, bool Previous) link, in CacheSlot<T> node, scoped in PreparedAcorinKey prepared = default)
    {
        var slots = _slots.PageFor(node.Slot);
        var offset = SlotPageBase.OffsetOf(node.Slot);
        slots.PrepareRemove(offset);
        if (Keyed != null)
        {
            Keyed.Retire(in node, in prepared);
            Inventory?.Remove(node.Key);
            slots.RetireIdentity(offset);
            _slots.Release(slots, offset, node.Slot);
            Count--;
            return;
        }

        Inventory?.Remove(node.Key);
        _ = Interlocked.Increment(ref _topologyVersion);
        if (link.Previous)
            Volatile.Write(ref _previous!.WritableBucket(link.Index), -1);
        else
            _table.Remove(link.Index, _slots);
        _slots.Release(slots, offset, node.Slot);
        _ = Interlocked.Increment(ref _topologyVersion);
        Count--;
    }

    private CacheSlot<T> AddKeyed(SlotKey key, int hash, in CacheEntryRead<T> entry, EvictionNode<T>? policy, long? bytes, bool recovering, scoped in PreparedAcorinKey prepared)
    {
        var position = Inventory == null ? default : RangeKeyInventory.Position.For(key);
        var metadata = entry with { Value = default };
        var node = _slots.Add(key, hash, in metadata, policy, bytes, out _);
        try
        {
            var value = Keyed!.PrepareValue(in node, key, entry.Value, recovering, out var retiredRevision, in prepared);
            node.WriteValue(key, value);
            Keyed.CompleteWrite(in node, key, value, retiredRevision);
            Inventory?.Add(in position);
            Count++;
            return node;
        }
        catch
        {
            ReleaseKeyedReservation(in node);
            throw;
        }
    }

    /// <summary>Searches for the node of a key without the cache lock.</summary>
    /// <param name="key">The key.</param>
    /// <param name="hash">The hash shared by text and UTF-8 lookups.</param>
    /// <param name="node">The node found, or <see langword="null" />.</param>
    /// <returns>
    /// <see cref="CacheReadOutcome.Present" /> when found, <see cref="CacheReadOutcome.Absent" /> when not, or <see cref="CacheReadOutcome.Unsure" /> when the
    /// store grew during a search that missed.
    /// </returns>
    private CacheReadOutcome Find(in CacheLookupKey key, int hash, out CacheSlot<T> node)
    {
        var version = Volatile.Read(ref _topologyVersion);
        var table = Volatile.Read(ref _table);
        var unsure = false;
        node = Search(table, in key, hash, ref unsure);
        if (!node.Exists && Volatile.Read(ref _previous) is { } previous)
            node = Search(previous, in key, hash, ref unsure);
        if (node.Exists)
            return CacheReadOutcome.Present;
        var stable = !unsure && (version & 1) == 0 && Volatile.Read(ref _topologyVersion) == version;
        return stable ? CacheReadOutcome.Absent : CacheReadOutcome.Unsure;
    }

    private int FindLink(BucketTable table, SlotKey key, int hash, long identity, out CacheSlot<T> node)
    {
        var index = table.IndexOf(hash);
        for (long visited = 0; visited < table.Length; visited++)
        {
            var slot = table.Head(index);
            if (slot == 0)
                break;

            if (slot > 0)
            {
                var slots = _slots.PageFor(slot);
                var offset = SlotPageBase.OffsetOf(slot);
                ref var storedHash = ref slots[offset];
                if (identity != 0 ? identity == slots.ReadIdentity(offset) : storedHash == hash && slots.ReadPayload(offset).Matches(key))
                {
                    node = new CacheSlot<T>(slots, slot, slots.ReadIdentity(offset));
                    return index;
                }
            }

            index = table.NextIndex(index);
        }

        node = default;
        return -1;
    }

    private CacheSlot<T> Search(BucketTable table, in CacheLookupKey key, int hash, ref bool unsure)
    {
        var index = table.IndexOf(hash);
        for (long visited = 0; visited < table.Length; visited++)
        {
            var slot = table.Head(index);
            if (slot == 0)
                break;

            if (slot > 0 && _slots.ReadPage(slot) is { } page)
            {
                ref var storedHash = ref page[SlotPageBase.OffsetOf(slot)];
                var identity = page.ReadIdentity(SlotPageBase.OffsetOf(slot));
                if (identity > 0 && storedHash == hash)
                {
                    var node = new CacheSlot<T>(page, slot, identity);
                    if (node.MatchesPublished(in key, ref unsure))
                        return node;
                }
            }

            index = table.NextIndex(index);
        }

        return default;
    }

    private void TransferSlot(BucketTable table, int[] source, int index, int slot)
    {
        // Obtain the destination page before unlinking, so allocation failure leaves the node reachable.
        var page = _slots.PageFor(slot);
        var offset = SlotPageBase.OffsetOf(slot);
        ref var storedHash = ref page[offset];
        ref var destination = ref table.InsertPosition(storedHash);
        if (destination == 0)
            table.Used++;
        Volatile.Write(ref destination, slot);
        Volatile.Write(ref source[index], -1);
    }

    /// <summary>Tracks resident and backed keys by range, preview slot and scan position under the group lock.</summary>
    internal sealed class KeyInventory
    {
        private readonly RangeKeyInventory _ranges = new();
        private readonly ScanKeyInventory _scanKeys = new();
        private readonly SlotIndex _slots = new();

        private long _membershipRevision;

        internal long MembershipRevision => Volatile.Read(ref _membershipRevision);

        internal void Add(in RangeKeyInventory.Position position)
        {
            Volatile.Write(ref _membershipRevision, _membershipRevision + 1);
            var key = position.Key;
            _ranges.Add(in position);
            _slots.Add(PreviewSlotHash.GetSlot(key.Key), key);
            _scanKeys.Add(key);
        }

        internal int CopyRangeKeys(int stored, ulong start, UInt128 end, SlotKey? after, Span<SlotKey> page)
        {
            // Both counts belong to the same writer lock. A partial rebuild cannot prove an empty interval.
            return _ranges.Count == stored
                ? _ranges.CopyRangeKeys(start, end, after, page)
                : throw new InvalidOperationException("The range key inventory does not cover the physical store.");
        }

        internal int CopyScanKeysAfter(string cacheName, string afterKey, Span<string> destination) => _scanKeys.CopyAfter(cacheName, afterKey, destination);

        internal SlotKey[] CopySlotKeys(int slot) => _slots.TryGetKeys(slot, out var keys) ? [.. keys] : [];

        internal void Remove(SlotKey key)
        {
            Volatile.Write(ref _membershipRevision, _membershipRevision + 1);
            _ranges.Remove(key);
            _slots.Remove(PreviewSlotHash.GetSlot(key.Key), key);
            _scanKeys.Remove(key);
        }

        private sealed class SlotIndex
        {
            private readonly Dictionary<int, HashSet<SlotKey>> _keysBySlot = [];

            internal void Add(int slot, SlotKey key)
            {
                if (!_keysBySlot.TryGetValue(slot, out var keys))
                {
                    keys = [];
                    _keysBySlot.Add(slot, keys);
                }

                _ = keys.Add(key);
            }

            internal void Remove(int slot, SlotKey key)
            {
                if (_keysBySlot.TryGetValue(slot, out var keys) && keys.Remove(key) && keys.Count == 0)
                    _ = _keysBySlot.Remove(slot);
            }

            internal bool TryGetKeys(int slot, [NotNullWhen(true)] out HashSet<SlotKey>? keys) => _keysBySlot.TryGetValue(slot, out keys);
        }
    }

    /// <summary>Keeps small indexes in one array and allocates pages on demand for larger indexes.</summary>
    private sealed class BucketTable
    {
        private const int PageBits = 13;
        private const int PageSize = 1 << PageBits;
        private readonly int[]? _buckets;
        private readonly int _hashShift;
        private readonly int[]?[] _pages;

        internal BucketTable(long length)
        {
            Length = length;
            _hashShift = HashBits - BitOperations.Log2(uint.CreateChecked(length));
            if (length <= PageSize)
            {
                _buckets = new int[length];
                _pages = [];
            }
            else
            {
                _pages = new int[length >> PageBits][];
            }
        }

        internal long Length { get; }

        internal long Used { get; set; }

        internal static int Offset(int index) => index & (PageSize - 1);

        internal int Head(int index) => Page(index) is { } page ? Volatile.Read(ref page[Offset(index)]) : 0;

        internal int IndexOf(int hash) => unchecked(hash * FibonacciMultiplier) >>> _hashShift;

        internal ref int InsertPosition(int hash)
        {
            var index = IndexOf(hash);
            for (long visited = 0; visited < Length; visited++)
            {
                if (Head(index) <= 0)
                    return ref WritableBucket(index);
                index = NextIndex(index);
            }

            throw new InvalidOperationException("The slot index is full.");
        }

        internal bool NeedsRebuild(int count) => Used >= Length - (Length >> FreeBucketShift) && (Length < MaximumBuckets || Used - count >= Length / 4);

        internal int NextIndex(int index) => unchecked(index + 1) & int.CreateTruncating(Length - 1);

        internal int[]? Page(int index) => _buckets ?? Volatile.Read(ref _pages[index >> PageBits]);

        internal void Remove(int index, SlotDirectory<T> slots)
        {
            // Close short probe chains in place. A long chain keeps a tombstone for the
            // incremental rebuild so a single removal has bounded work under the writer lock.
            var hole = index;
            var mask = int.CreateTruncating(Length - 1);
            for (var i = 0; i < TransferBudget; i++)
            {
                index = NextIndex(index);
                var slot = Head(index);
                if (slot == 0)
                {
                    Volatile.Write(ref WritableBucket(hole), 0);
                    Used--;
                    return;
                }

                if (slot < 0)
                    continue;
                var hash = slots.PageFor(slot)[SlotPageBase.OffsetOf(slot)];
                var home = IndexOf(hash);
                if (((hole - home) & mask) >= ((index - home) & mask))
                    continue;
                Volatile.Write(ref WritableBucket(hole), slot);
                hole = index;
            }

            Volatile.Write(ref WritableBucket(hole), -1);
        }

        internal ref int WritableBucket(int index)
        {
            if (_buckets != null)
                return ref _buckets[index];

            ref var slot = ref _pages[index >> PageBits];
            var page = slot;
            if (page != null)
                return ref page[Offset(index)];
            page = new int[PageSize];
            Volatile.Write(ref slot, page);

            return ref page[Offset(index)];
        }
    }
}
