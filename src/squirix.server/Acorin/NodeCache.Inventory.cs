using System;
using System.Collections.Generic;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin.Cache;
using Squirix.Server.Acorin.Index;
using Squirix.Server.Acorin.Primitives;

namespace Squirix.Server.Acorin;

internal sealed partial class NodeCache<T>
{
    internal InventoryTraversal Inventory { get; }

    internal sealed class InventoryTraversal
    {
        private const int ScanPageSize = 256;
        private readonly Group<T>[] _groups;

        internal InventoryTraversal(Group<T>[] groups)
        {
            _groups = groups;
        }

        internal int PartitionCount => _groups.Length;

        internal long StorageRevision(int partition) => _groups[partition].StorageRevision;

        internal bool TryReadStorage(int partition, int offset, int pages, Span<StorageCell> cells, out StoragePage page) =>
            _groups[partition].TryReadStorage(offset, pages, cells, out page);

        internal async IAsyncEnumerable<(SlotKey Key, SlotEntry<T> Entry)> EnumerateSlotAsync(int slot, [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            foreach (var group in _groups)
                await foreach (var entry in group.EnumerateSlotAsync(slot, cancellationToken).ConfigureAwait(false))
                    yield return entry;
        }

        internal async IAsyncEnumerable<SlotKey> EnumerateKeysAsync(int slot, bool includeExpired, [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            foreach (var group in _groups)
                await foreach (var key in group.EnumerateKeysAsync(slot, includeExpired, cancellationToken).ConfigureAwait(false))
                    yield return key;
        }

        /// <summary>
        /// A cursor is a traversal aid only. An authoritative empty proof also needs the
        /// replica apply fence: a concurrent insertion can fall behind an advanced cursor.
        /// </summary>
        /// <param name="start">The inclusive lower bound.</param>
        /// <param name="end">The exclusive upper bound.</param>
        /// <param name="includeExpired">Whether to include entries awaiting expiration cleanup.</param>
        /// <param name="cancellationToken">Cancels the asynchronous operation.</param>
        /// <returns>The matching keys in inventory order.</returns>
        internal async IAsyncEnumerable<SlotKey> EnumerateRangeKeysAsync(
            ulong start,
            UInt128 end,
            bool includeExpired,
            [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            RangeKeyInventory.ValidateBounds(start, end);

            var queue = new PriorityQueue<RangePage, SlotKey>(_groups.Length, Comparer<SlotKey>.Create(RangeKeyInventory.Compare));
            foreach (var group in _groups)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var page = new RangePage(group);
                if (page.Advance(start, end))
                    queue.Enqueue(page, page.Current);
            }

            var visited = 0;
            while (queue.TryDequeue(out var page, out var key))
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (page.Group.IsIndexedKey(key, includeExpired))
                    yield return key;

                cancellationToken.ThrowIfCancellationRequested();
                if (page.Advance(start, end))
                    queue.Enqueue(page, page.Current);

                if (++visited % ScanPageSize == 0)
                    await Task.Yield();
            }
        }

        internal async IAsyncEnumerable<string> EnumerateScanKeysAsync(string cacheName, string afterKey, [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            var scratch = new string[ScanPageSize];
            var next = new List<ScanCandidate>(ScanPageSize);
            while (true)
            {
                cancellationToken.ThrowIfCancellationRequested();
                CopyScanCandidates(cacheName, afterKey, scratch, next, cancellationToken);
                var count = Math.Min(next.Count, ScanPageSize);
                for (var i = 0; i < count; i++)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    var candidate = next[i];
                    if (candidate.Group.IsIndexedKey(cacheName, candidate.Key, false))
                        yield return candidate.Key;
                }

                if (count < ScanPageSize)
                    yield break;

                afterKey = next[count - 1].Key;
                await Task.Yield();
            }
        }

        private void CopyScanCandidates(string cacheName, string afterKey, string[] scratch, List<ScanCandidate> next, CancellationToken cancellationToken)
        {
            next.Clear();
            foreach (var group in _groups)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var count = group.CopyScanKeysAfter(cacheName, afterKey, scratch);
                for (var i = 0; i < count; i++)
                    next.Add(new ScanCandidate(scratch[i], group));
            }

            // A key resides in a single Acorin group. Group order is unrelated to ordinal key order.
            next.Sort(static (left, right) => string.CompareOrdinal(left.Key, right.Key));
        }

        private readonly record struct ScanCandidate(string Key, Group<T> Group);

        private sealed class RangePage
        {
            private readonly SlotKey[] _keys = new SlotKey[ScanPageSize];
            private int _index = -1;
            private int _count;

            internal RangePage(Group<T> group)
            {
                Group = group;
            }

            internal Group<T> Group { get; }

            internal SlotKey Current => _keys[_index];

            internal bool Advance(ulong start, UInt128 end)
            {
                if (_index + 1 < _count)
                {
                    _index++;
                    return true;
                }

                if (_count is > 0 and < ScanPageSize)
                    return false;

                _count = Group.CopyRangeKeys(start, end, _index < 0 ? null : Current, _keys);
                _index = 0;
                return _count > 0;
            }
        }
    }
}
