using System;
using System.Collections.Generic;
using System.Text;
using Squirix.Server.Acorin.Primitives;
using Squirix.Transport.Wire.Primitives;

namespace Squirix.Server.Acorin.Index;

/// <summary>Ordered range cursors maintained under the same writer lock as the slot directory.</summary>
internal sealed class RangeKeyInventory
{
    private static readonly UTF8Encoding StrictUtf8 = new(false, true);
    private readonly SortedSet<Position> _keys = [];

    internal int Count => _keys.Count;

    internal static int Compare(SlotKey left, SlotKey right) => Position.For(left).CompareTo(Position.For(right));

    internal static void ValidateBounds(ulong start, UInt128 end)
    {
        if (end <= start || end > ((UInt128)1 << 64))
            throw new ArgumentOutOfRangeException(nameof(end));
    }

    internal void Add(in Position position) => _ = _keys.Add(position);

    internal void Remove(SlotKey key) => _ = _keys.Remove(Position.For(key));

    internal int CopyRangeKeys(ulong start, UInt128 end, SlotKey? after, Span<SlotKey> page)
    {
        ValidateBounds(start, end);

        var lower = new Position(start, default);
        if (after is { } cursor)
        {
            var position = Position.For(cursor);
            if (position.Hash >= end)
                return 0;
            if (position.Hash >= start)
                lower = position;
        }

        if (page.IsEmpty)
            return 0;

        // A null namespace sorts before every real key, so the inclusive view excludes the end hash.
        var count = 0;
        foreach (var position in _keys.GetViewBetween(lower, new Position(end, default)))
        {
            if (after == position.Key)
                continue;

            page[count++] = position.Key;
            if (count == page.Length)
                break;
        }

        return count;
    }

    internal readonly record struct Position(UInt128 Hash, SlotKey Key) : IComparable<Position>
    {
        public static bool operator <(in Position left, in Position right)
        {
            return left.CompareTo(right) < 0;
        }

        public static bool operator <=(in Position left, in Position right)
        {
            return left.CompareTo(right) <= 0;
        }

        public static bool operator >(in Position left, in Position right)
        {
            return left.CompareTo(right) > 0;
        }

        public static bool operator >=(in Position left, in Position right)
        {
            return left.CompareTo(right) >= 0;
        }

        public int CompareTo(Position other)
        {
            var order = Hash.CompareTo(other.Hash);
            if (order != 0)
                return order;
            if (Key.Namespace == null || other.Key.Namespace == null)
                return string.CompareOrdinal(Key.Namespace, other.Key.Namespace);

            order = CompareUtf8(Key.Namespace, other.Key.Namespace);
            return order != 0 ? order : CompareUtf8(Key.Key, other.Key.Key);
        }

        internal static Position For(SlotKey key)
        {
            _ = StrictUtf8.GetByteCount(key.Namespace);
            return new Position(RangePartitioner.Hash(key.Key), key);
        }

        /// <summary>Compares scalar values in UTF-8 order, including supplementary characters.</summary>
        /// <param name="left">The left operand.</param>
        /// <param name="right">The right operand.</param>
        /// <returns>The ordinal ordering of the UTF-8 byte sequences.</returns>
        private static int CompareUtf8(string left, string right)
        {
            var a = left.EnumerateRunes();
            var b = right.EnumerateRunes();
            while (a.MoveNext())
            {
                if (!b.MoveNext())
                    return 1;
                var order = a.Current.Value.CompareTo(b.Current.Value);
                if (order != 0)
                    return order;
            }

            return b.MoveNext() ? -1 : 0;
        }
    }
}
