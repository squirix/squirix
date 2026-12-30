using System;
using Squirix.Server.Acorin.Index;
using Squirix.Server.Acorin.Primitives;

namespace Squirix.Server.Acorin;

internal sealed partial class NodeCache<T>
{
    internal int MutationGroupIndex(SlotKey key)
    {
        if (HasCapacity)
            return PolicyGroupIndex(key.Namespace);
        using var encoded = PrepareRoute(key, stackalloc byte[256], out var index, out _);
        return index;
    }

    internal void ApplyDecided(int groupIndex, ReadOnlySpan<DecidedMutation<T>> effects)
    {
        const int maxApplyCount = 32;
        ArgumentOutOfRangeException.ThrowIfNegative(groupIndex);
        ArgumentOutOfRangeException.ThrowIfGreaterThanOrEqual(groupIndex, _groups.Length);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(effects.Length, maxApplyCount);

        var group = _groups[groupIndex];
        if (effects.Length == 1)
        {
            ref readonly var single = ref effects[0];
            ValidateEffect(in single);
            using var encoded = PrepareRoute(single.Key, stackalloc byte[256], out var index, out var prepared);
            CheckGroup(groupIndex, index);
            group.ApplySingle(in single, in prepared);
            return;
        }

        if (_backing == null)
        {
            foreach (ref readonly var effect in effects)
            {
                ValidateEffect(in effect);
                CheckGroup(groupIndex, MutationGroupIndex(effect.Key));
            }

            if (!_eviction.Enabled)
            {
                group.ApplyResident(effects);
            }
            else
            {
                foreach (ref readonly var effect in effects)
                    group.ApplySingle(in effect, default);
            }

            return;
        }

        ApplyBacked(groupIndex, effects);
    }

    private static void CheckGroup(int expected, int actual)
    {
        if (expected != actual)
            throw new ArgumentException("A mutation belongs to another group.", nameof(actual));
    }

    private void ApplyBacked(int groupIndex, ReadOnlySpan<DecidedMutation<T>> effects)
    {
        // Keep short encodings only for this call. Oversized keys release their rentals before the next key.
        Span<byte> buffer = stackalloc byte[2048];
        Span<(ulong Hash, int Length)> routes = stackalloc (ulong, int)[effects.Length];
        var available = buffer;
        for (var i = 0; i < effects.Length; i++)
        {
            ref readonly var effect = ref effects[i];
            ValidateEffect(in effect);
            using var encoded = PrepareRoute(effect.Key, available, out var actual, out var prepared);
            CheckGroup(groupIndex, actual);
            var length = encoded.Bytes.Length <= available.Length ? encoded.Bytes.Length : 0;
            routes[i] = (prepared.Hash.GetValueOrDefault(), length);
            available = available[length..];
        }

        // A spill can stall. Keep each backing publication independent of its neighbours.
        var group = _groups[groupIndex];
        for (var i = 0; i < effects.Length; i++)
        {
            ref readonly var effect = ref effects[i];
            var (hash, length) = routes[i];
            var lookup = new CacheLookupKey(effect.Key.Namespace, effect.Key.Key);
            using var encoded = new KeyedSlotIndex<T>.EncodedKey(in lookup, available, buffer[..length]);
            var prepared = new PreparedAcorinKey(encoded.Bytes, hash, null);
            group.ApplySingle(in effect, in prepared);
            buffer = buffer[length..];
        }
    }

    private void ValidateEffect(in DecidedMutation<T> effect)
    {
        if (effect.Entry is { Expiration: not null } or { Version: < 1 })
            throw new ArgumentException("A decided entry requires an absolute deadline or none and a positive version.", nameof(effect));
        if (effect.Victim is { } victim && (!HasCapacity || effect.Entry == null || !string.Equals(victim.Namespace, effect.Key.Namespace, StringComparison.Ordinal)))
            throw new ArgumentException("A victim requires a capacity write in its namespace.", nameof(effect));
    }
}
