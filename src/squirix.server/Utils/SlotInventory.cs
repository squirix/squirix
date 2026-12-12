using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using Squirix.Server.Attributes;

namespace Squirix.Server.Utils;

/// <summary>Sparse Redis slot membership maintained under the owning table's writer lock.</summary>
/// <typeparam name="TKey">The key identity stored in a slot.</typeparam>
[Mutable]
internal sealed class SlotInventory<TKey>
    where TKey : notnull
{
    private readonly Dictionary<int, HashSet<TKey>> _keysBySlot = [];

    internal void Add(int slot, TKey key)
    {
        if (!_keysBySlot.TryGetValue(slot, out var keys))
        {
            keys = [];
            _keysBySlot.Add(slot, keys);
        }

        _ = keys.Add(key);
    }

    internal void Remove(int slot, TKey key)
    {
        if (_keysBySlot.TryGetValue(slot, out var keys) && keys.Remove(key) && keys.Count == 0)
            _ = _keysBySlot.Remove(slot);
    }

    internal void Clear() => _keysBySlot.Clear();

    internal bool TryGetKeys(int slot, [NotNullWhen(true)] out HashSet<TKey>? keys) =>
        _keysBySlot.TryGetValue(slot, out keys);
}
