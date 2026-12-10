using System;
using System.Collections.Generic;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.LocalCache.Acorin;

namespace Squirix.Server.LocalCache;

/// <summary>Maintains eviction order per namespace and owner under the Acorin group write lock.</summary>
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

    internal (CacheKey Key, long Stamp)? SelectPressureVictimLocked(string group)
    {
        if (!_eviction.EvictOnMemoryPressure || !_scopes!.TryGetValue((string.Empty, group), out var scope))
            return null;

        var victim = scope.Victim();
        return victim == null ? null : (victim.Occupant.Key, victim.Stamp);
    }

    internal bool TryPlanInsert(CacheKey key, bool capacityDecided, CacheKey? plannedVictim, out EvictionNode<T>? victim)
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

        if (capacityDecided || _expiry != CacheExpiryAuthority.LocalClock || !HasCapacity ||
            !_scopes!.TryGetValue(ScopeOf(key), out var scope) || scope.Count < _eviction.Capacity)
            return true;

        victim = scope.Victim();
        return victim != null;
    }

    internal CacheSlot<T> Add((CacheKey Key, int Hash) target, in CacheEntryRead<T> entry, long? bytes, EvictionNode<T>? victim, out CacheSlot<T> removed, bool recovering, scoped in PreparedAcorinKey prepared)
    {
        removed = default;
        var scopeKey = ScopeOf(target.Key);
        if (_groupForKey != null && entry.ReplicaOrigin is { IsKnown: true } origin &&
            (!Guid.TryParseExact(scopeKey.Group, "N", out var group) || group != origin.Group))
            scopeKey.Group = origin.Group.ToString("N");
        var scope = GetOrAdd(scopeKey);

        var added = Insert(scopeKey, scope, target, in entry, bytes, recovering, in prepared);
        if (victim == null)
            return added;

        removed = victim.Occupant;
        _store.RemoveLocked(in removed);

        return added;
    }

    internal void ReassignLocked(in CacheSlot<T> slot, in ReplicaEntryOrigin origin)
    {
        // Activation installs the target origin before the catalog publishes the new owner.
        if (_groupForKey == null || !origin.IsKnown || slot.Policy is not { } old || old.Scope.ReplicaGroup == origin.Group)
            return;

        var target = GetOrAdd((old.Scope.Key.Namespace, origin.Group.ToString("N")));
        var replacement = new EvictionNode<T>(target) { Occupant = slot };
        target.Add(replacement);
        slot.SetPolicy(replacement);
        Remove(old);
    }

    internal void Remove(EvictionNode<T> bounded)
    {
        bounded.Scope.Remove(bounded);

        // Ownership may have moved since the entry was added. Retire the scope that actually held it.
        if (bounded.Scope.Count == 0 && _scopes != null)
            _ = _scopes.Remove(bounded.Scope.Key);
    }

    private EvictionScope<T> GetOrAdd((string Namespace, string Group) key)
    {
        if (!_scopes!.TryGetValue(key, out var scope))
        {
            scope = new EvictionScope<T>(_eviction.Policy, key);
            _scopes.Add(key, scope);
        }

        return scope;
    }

    private CacheSlot<T> Insert(
        (string Namespace, string Group) scopeKey,
        EvictionScope<T> scope,
        (CacheKey Key, int Hash) target,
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

    private (string Namespace, string Group) ScopeOf(CacheKey key) => (_eviction.EvictOnMemoryPressure ? string.Empty : key.Namespace, _groupForKey?.Invoke(key) ?? string.Empty);
}
