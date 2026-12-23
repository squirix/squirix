using System;
using System.Collections.Generic;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin.Index;
using Squirix.Server.Acorin.Primitives;
using Squirix.Transport.Wire.Primitives;

namespace Squirix.Server.Acorin.Cache;

internal sealed partial class Group<T>
{
    internal async IAsyncEnumerable<(SlotKey Key, SlotEntry<T> Entry)> EnumerateSlotAsync(int slot, [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        var produced = 0;
        foreach (var key in CopyInventory(slot))
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (!Reader.TryRead(key, false, out var read) || IsExpired(read.ExpiresUtc))
                continue;

            yield return (key, read.ToSlotEntry());
            if (++produced % 256 == 0)
                await Task.Yield();
        }
    }

    internal async IAsyncEnumerable<SlotKey> EnumerateKeysAsync(int? slot, bool includeExpired, [EnumeratorCancellation] CancellationToken cancellationToken)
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

    internal int CopyRangeKeys(ulong start, UInt128 end, SlotKey? after, Span<SlotKey> page)
    {
        lock (_lock)
        {
            var inventory = _store.Inventory ??
                            Guard.Throw<SlotStore<T>.KeyInventory>(new InvalidOperationException("Range traversal requires a complete catalog key index."));
            return inventory.CopyRangeKeys(_store.Count, start, end, after, page);
        }
    }

    internal int CopyScanKeysAfter(string cacheName, string afterKey, Span<string> page)
    {
        lock (_lock)
        {
            var inventory = _store.Inventory ??
                            Guard.Throw<SlotStore<T>.KeyInventory>(new InvalidOperationException("Ordered traversal requires the dynamic catalog key index."));
            return inventory.CopyScanKeysAfter(cacheName, afterKey, page);
        }
    }

    internal bool IsIndexedKey(SlotKey key, bool includeExpired)
    {
        lock (_lock)
            return _store.TryGetLocked(key, out var node) && (includeExpired || !IsExpired(node.ExpiresUtc));
    }

    internal bool IsIndexedKey(string cacheName, string key, bool includeExpired)
    {
        var lookup = new CacheLookupKey(cacheName, key);
        var hash = SlotKey.LookupHash(cacheName, key);
        lock (_lock)
            return _store.TryGetLocked(in lookup, hash, out var node) && (includeExpired || !IsExpired(node.ExpiresUtc));
    }

    private SlotKey[] CopyInventory(int? slot)
    {
        SlotKey[] keys;
        lock (_lock)
        {
            if (slot is { } selected && _store.Inventory is { } inventory)
                return inventory.CopySlotKeys(selected);

            keys = _store.CopyKeysLocked();
        }

        if (slot == null)
            return keys;

        var selectedKeys = new List<SlotKey>();
        foreach (var key in keys)
        {
            if (PreviewSlotHash.GetSlot(key.Key) == slot)
                selectedKeys.Add(key);
        }

        return [.. selectedKeys];
    }
}
