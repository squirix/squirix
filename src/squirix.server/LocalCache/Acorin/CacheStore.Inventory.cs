using System;
using System.Collections.Generic;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Core;

namespace Squirix.Server.LocalCache.Acorin;

internal sealed partial class CacheStore<T>
{
    private const int ScanPageSize = 256;

    public async IAsyncEnumerable<(CacheKey Key, NodeCacheEntry<T> Entry)> EnumerateSlotAsync(
        int slot, [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        foreach (var group in _groups)
        {
            await foreach (var entry in group.EnumerateSlotAsync(slot, cancellationToken).ConfigureAwait(false))
                yield return entry;
        }
    }

    public async IAsyncEnumerable<CacheKey> EnumerateKeysAsync(
        int? slot, bool includeExpired, [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        foreach (var group in _groups)
        {
            await foreach (var key in group.EnumerateKeysAsync(slot, includeExpired, cancellationToken).ConfigureAwait(false))
                yield return key;
        }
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
            if (next.Count == 0)
                yield break;

            var visited = 0;
            foreach (var candidate in next)
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (string.Equals(candidate.Key, afterKey, StringComparison.Ordinal))
                    continue;

                afterKey = candidate.Key;
                var key = new CacheKey(cacheName, afterKey);
                if (candidate.Group.IsIndexedKey(key, false))
                    yield return key;

                if (++visited == ScanPageSize)
                    break;
            }

            if (visited < ScanPageSize)
                yield break;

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

        // An Acorin partition is unrelated to Redis slot or ordinal order. Merge its candidates before advancing the cursor.
        next.Sort(static (left, right) => string.CompareOrdinal(left.Key, right.Key));
    }

    private readonly record struct ScanCandidate(string Key, CacheGroup<T> Group);
}
