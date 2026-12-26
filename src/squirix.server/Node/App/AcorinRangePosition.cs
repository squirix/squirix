using System;
using Squirix.Server.Acorin.Index;
using Squirix.Server.Core;

namespace Squirix.Server.Node.App;

/// <summary>Uses the engine's hash and canonical UTF-8 tie-break for both physical keys and handoff cursors.</summary>
internal readonly record struct AcorinRangePosition : IComparable<AcorinRangePosition>
{
    private readonly RangeKeyInventory.Position _position;

    private AcorinRangePosition(CacheKey key)
    {
        _position = RangeKeyInventory.Position.For(key.ToSlot());
    }

    internal UInt128 Hash => _position.Hash;

    internal CacheKey Key => _position.Key.ToCore();

    public static bool operator >(in AcorinRangePosition left, in AcorinRangePosition right)
    {
        return left.CompareTo(right) > 0;
    }

    public static bool operator >=(in AcorinRangePosition left, in AcorinRangePosition right)
    {
        return left.CompareTo(right) >= 0;
    }

    public static bool operator <(in AcorinRangePosition left, in AcorinRangePosition right)
    {
        return left.CompareTo(right) < 0;
    }

    public static bool operator <=(in AcorinRangePosition left, in AcorinRangePosition right)
    {
        return left.CompareTo(right) <= 0;
    }

    public int CompareTo(AcorinRangePosition other) => _position.CompareTo(other._position);

    internal static int Compare(CacheKey left, CacheKey right) => RangeKeyInventory.Compare(left.ToSlot(), right.ToSlot());

    internal static AcorinRangePosition For(CacheKey key) => new(key);
}
