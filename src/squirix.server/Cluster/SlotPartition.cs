using System;
using Squirix.Server.Attributes;
using Squirix.Transport.Wire;

namespace Squirix.Server.Cluster;

/// <summary>Balanced slot ranges for isolated fixtures and offline sampling.
/// Dynamic hosts always use the committed catalog instead.</summary>
[Immutable]
internal sealed class SlotPartition : INodeLocator
{
    private readonly string[] _owners;
    private readonly int _width;
    private readonly int _wideSlots;
    private readonly int _extra;

    internal SlotPartition(ReadOnlySpan<string> owners)
    {
        _owners = DistinctNodeIds.InInsertionOrder(owners);
        if (_owners.Length is 0 or > RedisHashSlot.Count)
            throw new ArgumentException("Each owner must receive at least one slot.", nameof(owners));

        Array.Sort(_owners, StringComparer.Ordinal);
        (_width, _extra) = Math.DivRem(RedisHashSlot.Count, _owners.Length);
        _wideSlots = _extra * (_width + 1);
    }

    /// <inheritdoc />
    public string GetOwner(string cacheName, string key)
    {
        if (_owners.Length == 1)
            return _owners[0];

        var slot = RedisHashSlot.GetSlot(key);
        return _owners[slot < _wideSlots ? slot / (_width + 1) : _extra + ((slot - _wideSlots) / _width)];
    }

    internal static int RangeSize(int position, int groups)
    {
        var (width, remainder) = Math.DivRem(RedisHashSlot.Count, groups);
        return width + (position < remainder ? 1 : 0);
    }
}
