using System;
using System.Collections.Generic;
using Squirix.Server.Acorin.Index;
using Squirix.Server.Acorin.Layout;
using Squirix.Server.Acorin.Primitives;

namespace Squirix.Server.Acorin.Cache;

/// <summary>Maintains eviction order per namespace and owner under the Acorin group write lock.</summary>
/// <typeparam name="T">The stored value type.</typeparam>
internal sealed class Eviction<T>
{
    private readonly AdmissionBounds _eviction;
    private readonly DeadlineAuthority _expiry;
    private readonly Func<string, string, string>? _groupForKey;
    private readonly Dictionary<(string Namespace, string Group), EvictionScope<T>>? _scopes;
    private readonly SlotStore<T> _store;

    internal Eviction(AdmissionBounds eviction, DeadlineAuthority expiry, Func<string, string, string>? groupForKey, SlotStore<T> store)
    {
        _eviction = eviction;
        _expiry = expiry;
        _groupForKey = groupForKey;
        _store = store;
        if (!eviction.Enabled)
            return;
        if (eviction.Capacity <= 0 || (eviction.EvictOnMemoryPressure && (eviction.Capacity != null || eviction.Policy != ReplacementPolicy.Lru)))
            throw new ArgumentOutOfRangeException(nameof(eviction));
        _scopes = [];
    }

    internal bool Enabled => _scopes != null;

    internal bool HasCapacity => _eviction.Capacity != null;

    /// <summary>Returns the key to evict for an insertion under a serialized durable mutation.</summary>
    /// <param name="key">The key being inserted.</param>
    /// <returns>The victim, or null if this write needs no eviction.</returns>
    internal SlotKey? SelectCapacityVictimLocked(SlotKey key)
    {
        if (!HasCapacity || _scopes == null || _store.TryGetLocked(key, out _) ||
            !_scopes.TryGetValue(ScopeOf(key), out var scope) || scope.Count < _eviction.Capacity)
            return null;

        return scope.Victim()?.Occupant.Key ?? key;
    }

    internal (SlotKey Key, long Stamp)? SelectPressureVictimLocked(string group)
    {
        if (!_eviction.EvictOnMemoryPressure || !_scopes!.TryGetValue((string.Empty, group), out var scope))
            return null;

        var victim = scope.Victim();
        return victim == null ? null : (victim.Occupant.Key, victim.Stamp);
    }

    internal bool TryPlanInsert(SlotKey key, bool capacityDecided, SlotKey? plannedVictim, out EvictionNode<T>? victim)
    {
        victim = null;
        if (plannedVictim is { } victimKey)
        {
            // LFU can decline an insertion if all current entries have been read.
            if (victimKey == key)
                return false;

            if (_store.TryGetLocked(victimKey, out var existing))
                victim = existing.Policy;
        }

        if (capacityDecided || _expiry != DeadlineAuthority.LocalClock || !HasCapacity ||
            !_scopes!.TryGetValue(ScopeOf(key), out var scope) || scope.Count < _eviction.Capacity)
            return true;

        victim = scope.Victim();
        return victim != null;
    }

    internal CacheSlot<T> Add((SlotKey Key, int Hash) target, in CacheEntryRead<T> entry, long? bytes, EvictionNode<T>? victim, out CacheSlot<T> removed, bool recovering, scoped in PreparedAcorinKey prepared)
    {
        removed = default;
        var scopeKey = ScopeOf(target.Key);
        if (!_scopes!.TryGetValue(scopeKey, out var scope))
        {
            scope = new EvictionScope<T>(_eviction.Policy);
            _scopes.Add(scopeKey, scope);
        }

        var added = Insert(scopeKey, scope, target, in entry, bytes, recovering, in prepared);
        if (victim == null)
            return added;

        removed = victim.Occupant;
        _store.RemoveLocked(in removed);

        return added;
    }

    internal void Remove(in CacheSlot<T> node, EvictionNode<T> bounded)
    {
        bounded.Scope.Remove(bounded);
        if (bounded.Scope.Count == 0 && _scopes != null)
            _ = _scopes.Remove(ScopeOf(node.Key));
    }

    private CacheSlot<T> Insert(
        (string Namespace, string Group) scopeKey,
        EvictionScope<T> scope,
        (SlotKey Key, int Hash) target,
        in CacheEntryRead<T> entry,
        long? bytes,
        bool recovering,
        scoped in PreparedAcorinKey prepared)
    {
        var node = new EvictionNode<T>(scope);
        scope.Add(node);
        try
        {
            node.Occupant = _store.AddLocked(target.Key, target.Hash, in entry, node, bytes, recovering, in prepared);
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

    private (string Namespace, string Group) ScopeOf(SlotKey key) => (_eviction.EvictOnMemoryPressure ? string.Empty : key.Namespace, _groupForKey?.Invoke(key.Namespace, key.Key) ?? string.Empty);
}
