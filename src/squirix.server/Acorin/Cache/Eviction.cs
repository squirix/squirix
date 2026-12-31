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

    internal int FreeSlots(SlotKey key) =>
        _eviction.Capacity.GetValueOrDefault() - (_scopes!.TryGetValue(ScopeOf(key), out var scope) ? scope.Count : 0);

    internal CacheSlot<T> Add(
        (SlotKey Key, int Hash, string? PolicyGroup) target,
        in CacheEntryRead<T> entry,
        long? bytes,
        EvictionNode<T>? victim,
        out CacheSlot<T> removed,
        bool recovering,
        scoped in PreparedAcorinKey prepared)
    {
        removed = default;
        var scopeKey = ScopeOf(target.Key, target.PolicyGroup);
        if (_groupForKey != null && entry.ReplicaOrigin is { IsKnown: true } origin && (!Guid.TryParseExact(scopeKey.Group, "N", out var group) || group != origin.Group))
            scopeKey.Group = origin.Group.ToString("N");
        var scope = GetOrAdd(scopeKey);

        var added = Insert(scopeKey, scope, (target.Key, target.Hash), in entry, bytes, recovering, in prepared);
        if (victim == null)
            return added;

        removed = victim.Occupant;
        _store.RemoveLocked(in removed);

        return added;
    }

    /// <summary>
    /// The catalog can still name the source during activation. Use the actual policy membership
    /// under the store lock, and let the caller decide whether its committed grant is exhausted.
    /// </summary>
    /// <param name="key">The cache key.</param>
    /// <param name="group">The replica group.</param>
    /// <returns>The existing entry and possible victim when inspection is available.</returns>
    internal (bool Exists, SlotKey? Victim)? InspectGrantLocked(SlotKey key, string group)
    {
        if (!HasCapacity || _scopes == null || _groupForKey == null)
            return null;

        if (_store.TryGetLocked(key, out var slot))
        {
            if (slot.Policy is not { } member || member.Scope.Key != (key.Namespace, group) || !slot.ReplicaOrigin.IsKnown || slot.ReplicaOrigin.Group != member.Scope.ReplicaGroup)
                return null;

            return (true, null);
        }

        if (!_scopes.TryGetValue((key.Namespace, group), out var scope) || scope.Victim() is not { } victim)
            return (false, null);

        var occupant = victim.Occupant;
        if (!ReferenceEquals(occupant.Policy, victim) || !occupant.ReplicaOrigin.IsKnown || occupant.ReplicaOrigin.Group != scope.ReplicaGroup)
            return null;

        return (false, occupant.Key);
    }

    internal void ReassignLocked(in CacheSlot<T> slot, in EntryOrigin origin)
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

    /// <summary>Returns the key to evict for an insertion under a serialized durable mutation.</summary>
    /// <param name="key">The key being inserted.</param>
    /// <returns>The victim, or null if this write needs no eviction.</returns>
    internal SlotKey? SelectCapacityVictimLocked(SlotKey key)
    {
        if (!HasCapacity || _scopes == null || _store.TryGetLocked(key, out _) || !_scopes.TryGetValue(ScopeOf(key), out var scope) || scope.Count < _eviction.Capacity)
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

    internal string ResolveGroup(SlotKey key) => _groupForKey?.Invoke(key.Namespace, key.Key) ?? string.Empty;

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

        if (capacityDecided || _expiry != DeadlineAuthority.LocalClock || !HasCapacity || !_scopes!.TryGetValue(ScopeOf(key), out var scope) || scope.Count < _eviction.Capacity)
            return true;

        victim = scope.Victim();
        return victim != null;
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

    private (string Namespace, string Group) ScopeOf(SlotKey key, string? policyGroup = null) =>
        (_eviction.EvictOnMemoryPressure ? string.Empty : key.Namespace, policyGroup ?? ResolveGroup(key));
}
