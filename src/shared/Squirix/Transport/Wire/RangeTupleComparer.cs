using System;

namespace Squirix.Transport.Wire;

/// <summary>Orders transfer cursors using the complete key identity when partition hashes collide.</summary>
internal static class RangeTupleComparer
{
    internal static int Compare(
        ulong leftHash,
        ReadOnlySpan<byte> leftNamespace,
        ReadOnlySpan<byte> leftKey,
        ulong rightHash,
        ReadOnlySpan<byte> rightNamespace,
        ReadOnlySpan<byte> rightKey)
    {
        var order = leftHash.CompareTo(rightHash);
        if (order != 0)
            return order;

        order = leftNamespace.SequenceCompareTo(rightNamespace);
        return order != 0 ? order : leftKey.SequenceCompareTo(rightKey);
    }
}
