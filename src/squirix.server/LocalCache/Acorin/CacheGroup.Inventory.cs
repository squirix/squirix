using System;
using System.Collections.Generic;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Core;

namespace Squirix.Server.LocalCache.Acorin;

internal sealed partial class CacheGroup<T>
{
    internal async IAsyncEnumerable<(CacheKey Key, NodeCacheEntry<T> Entry)> EnumerateSlotAsync(
        int slot, [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        var produced = 0;
        foreach (var key in CopyInventory(slot))
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (!Reader.TryRead(key, false, out var read) || IsExpired(read.ExpiresUtc))
                continue;

            yield return (key, read.ToEntry());
            if (++produced % 256 == 0)
                await Task.Yield();
        }
    }

    internal async IAsyncEnumerable<CacheKey> EnumerateKeysAsync(
        int? slot, bool includeExpired, [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        var produced = 0;
        foreach (var key in CopyInventory(slot))
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (!IsIndexedKey(key, includeExpired))
                continue;

            yield return key;
            if (++produced % 256 == 0)
                await Task.Yield();
        }
    }

    internal int CopyScanKeysAfter(string cacheName, string afterKey, Span<string> page)
    {
        lock (_lock)
            return _store.CopyScanKeysAfterLocked(cacheName, afterKey, page);
    }

    internal bool IsIndexedKey(CacheKey key, bool includeExpired)
    {
        lock (_lock)
            return _store.TryGetLocked(key, out var node) && (includeExpired || !IsExpired(node.ExpiresUtc));
    }

    private CacheKey[] CopyInventory(int? slot)
    {
        lock (_lock)
            return slot is { } selected ? _store.CopySlotKeysLocked(selected) : _store.CopyKeysLocked();
    }
}
