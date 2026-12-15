using System;
using System.Collections.Generic;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Core;

namespace Squirix.Server.LocalCache.Acorin;

internal sealed partial class CacheStore<T>
{
    public ILocalCacheSlotInventory<T> Inventory { get; }

    private sealed class InventoryTraversal : ILocalCacheSlotInventory<T>
    {
        private const int ScanPageSize = 256;
        private readonly CacheGroup<T>[] _groups;

        internal InventoryTraversal(CacheGroup<T>[] groups)
        {
            _groups = groups;
        }

        public async IAsyncEnumerable<(CacheKey Key, NodeCacheEntry<T> Entry)> EnumerateSlotAsync(
            int slot, [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            foreach (var group in _groups)
                await foreach (var entry in group.EnumerateSlotAsync(slot, cancellationToken).ConfigureAwait(false))
                    yield return entry;
        }

        public async IAsyncEnumerable<CacheKey> EnumerateKeysAsync(
            int? slot, bool includeExpired, [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            foreach (var group in _groups)
                await foreach (var key in group.EnumerateKeysAsync(slot, includeExpired, cancellationToken).ConfigureAwait(false))
                    yield return key;
        }

        public async IAsyncEnumerable<CacheKey> EnumerateScanKeysAsync(
            string cacheName, string afterKey, [EnumeratorCancellation] CancellationToken cancellationToken)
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
                    var key = new CacheKey(cacheName, candidate.Key);
                    if (candidate.Group.IsIndexedKey(key, false))
                        yield return key;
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

        private readonly record struct ScanCandidate(string Key, CacheGroup<T> Group);
    }
}
