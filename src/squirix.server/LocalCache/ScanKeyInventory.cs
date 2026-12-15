using System;
using System.Collections.Generic;
using Squirix.Server.Attributes;
using Squirix.Server.Core;

namespace Squirix.Server.LocalCache;

/// <summary>Tracks resident keys in cursor order under the cache writer lock.</summary>
[Mutable]
internal sealed class ScanKeyInventory
{
    private readonly Dictionary<string, SortedSet<string>> _namespaces = new(0, StringComparer.Ordinal);

    internal void Add(CacheKey key)
    {
        if (_namespaces.TryGetValue(key.Namespace, out var keys))
            _ = keys.Add(key.Key);
        else
            _namespaces.Add(key.Namespace, new SortedSet<string>([key.Key], StringComparer.Ordinal));
    }

    internal void Remove(CacheKey key)
    {
        if (_namespaces.TryGetValue(key.Namespace, out var keys) && keys.Remove(key.Key) && keys.Count == 0)
            _ = _namespaces.Remove(key.Namespace);
    }

    internal int CopyAfter(string cacheName, string afterKey, Span<string> destination)
    {
        if (destination.IsEmpty || !_namespaces.TryGetValue(cacheName, out var keys) ||
            keys.Max is not { } upper || string.CompareOrdinal(afterKey, upper) >= 0)
            return 0;

        var count = 0;
        foreach (var key in keys.GetViewBetween(afterKey, upper))
        {
            if (string.Equals(key, afterKey, StringComparison.Ordinal))
                continue;

            destination[count++] = key;
            if (count == destination.Length)
                break;
        }

        return count;
    }
}
