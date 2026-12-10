using System;
using System.Collections.Generic;
using Squirix.Server.Attributes;
using Squirix.Server.Core;

namespace Squirix.Server.LocalCache;

/// <summary>Maintains eviction order per namespace and owner using the physical cache’s write lock.</summary>
/// <typeparam name="T">The stored value type.</typeparam>
[Mutable]
internal sealed class CacheEviction<T>
{
    private readonly EvictionOptions _eviction;
    private readonly CacheExpiryAuthority _expiry;
    private readonly Func<CacheKey, string>? _groupForKey;
    private readonly Dictionary<(string Namespace, string Group), EvictionScope<T>>? _scopes;
    private readonly SlotStore<T> _store;

    internal CacheEviction(EvictionOptions eviction, CacheExpiryAuthority expiry, Func<CacheKey, string>? groupForKey, SlotStore<T> store)
    {
        _eviction = eviction;
        _expiry = expiry;
        _groupForKey = groupForKey;
        _store = store;
        if (!eviction.Enabled)
            return;
        if (eviction.Capacity <= 0 || (eviction.EvictOnMemoryPressure && (eviction.Capacity != null || eviction.Policy != EvictionPolicyType.Lru)))
            throw new ArgumentOutOfRangeException(nameof(eviction));
        _scopes = [];
    }

    internal bool Enabled => _scopes != null;

    internal bool HasCapacity => _eviction.Capacity != null;

    /// <summary>Returns the key to evict for an insertion under a serialized durable mutation.</summary>
    /// <param name="key">The key being inserted.</param>
    /// <returns>The victim, or null if this write needs no eviction.</returns>
    internal CacheKey? SelectCapacityVictimLocked(CacheKey key)
    {
        if (!HasCapacity || _scopes == null || _store.TryGetLocked(key, out _) ||
            !_scopes.TryGetValue(ScopeOf(key), out var scope) || scope.Count < _eviction.Capacity)
            return null;

        return scope.Victim()?.Occupant.Key ?? key;
    }

    internal CacheKey? SelectPressureVictimLocked(string group) =>
        _eviction.EvictOnMemoryPressure && _scopes!.TryGetValue((string.Empty, group), out var scope)
            ? scope.Victim()?.Occupant.Key
            : null;

    internal CacheSlot<T> Add(CacheKey key, int hash, NodeCacheEntry<T> entry, long? bytes, out CacheSlot<T> removed, bool capacityDecided, CacheKey? plannedVictim)
    {
        removed = default;
        var scopeKey = ScopeOf(key);
        if (!_scopes!.TryGetValue(scopeKey, out var scope))
        {
            scope = new EvictionScope<T>(_eviction.Policy, scopeKey);
            _scopes.Add(scopeKey, scope);
        }

        EvictionNode<T>? victim = null;
        if (plannedVictim is { } victimKey)
        {
            // LFU can decline an insertion if all current entries have been read.
            if (victimKey == key)
                return default;

            if (_store.TryGetLocked(victimKey, out var existing))
                victim = existing.Policy;
        }

        if (!capacityDecided && _expiry == CacheExpiryAuthority.LocalClock && scope.Count >= _eviction.Capacity)
        {
            victim = scope.Victim();
            if (victim == null)
                return default;
        }

        var added = Insert(scopeKey, scope, key, hash, entry, bytes);
        if (victim == null)
            return added;

        removed = victim.Occupant;
        _store.RemoveLocked(in removed);

        return added;
    }

    internal void Remove(EvictionNode<T> bounded)
    {
        bounded.Scope.Remove(bounded);

        // Ownership may have moved since the entry was added. Retire the scope that actually held it.
        if (bounded.Scope.Count == 0 && _scopes != null)
            _ = _scopes.Remove(bounded.Scope.Key);
    }

    private CacheSlot<T> Insert(
        (string Namespace, string Group) scopeKey,
        EvictionScope<T> scope,
        CacheKey key,
        int hash,
        NodeCacheEntry<T> entry,
        long? bytes)
    {
        var node = new EvictionNode<T>(scope);
        scope.Add(node);
        try
        {
            node.Occupant = _store.AddLocked(key, hash, entry, node, bytes);
        }
        catch
        {
            scope.Remove(node);
            if (scope.Count == 0)
                _ = _scopes!.Remove(scopeKey);
            throw;
        }

        return node.Occupant;
    }

    private (string Namespace, string Group) ScopeOf(CacheKey key) => (_eviction.EvictOnMemoryPressure ? string.Empty : key.Namespace, _groupForKey?.Invoke(key) ?? string.Empty);
}
