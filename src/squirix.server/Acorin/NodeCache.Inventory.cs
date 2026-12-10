using System;
using System.Collections.Generic;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin.Cache;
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
    }
}
