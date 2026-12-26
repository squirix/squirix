using System;
using System.Buffers.Binary;

namespace Squirix.Transport.Wire;

/// <summary>Encodes one half-open range boundary for a complete keyspace map.</summary>
internal static class RangeBoundaryCodec
{
    internal const int EndSize = 1;
    internal const int FiniteSize = 1 + sizeof(ulong);

    internal static readonly UInt128 EndOfSpace = (UInt128)1 << 64;
    private const byte EndTag = 1;

    private const byte FiniteTag = 0;

    /// <summary>Decodes exactly one field. The caller supplies its position in the complete map.</summary>
    /// <param name="source">Exact bytes of the boundary field.</param>
    /// <param name="isFinalUpperBound">Whether the field must encode the exclusive end of the keyspace.</param>
    /// <param name="value">Decoded boundary, or zero on failure.</param>
    /// <returns>True if the field is valid for its position.</returns>
    internal static bool TryRead(ReadOnlySpan<byte> source, bool isFinalUpperBound, out UInt128 value)
    {
        value = 0;
        if (isFinalUpperBound)
        {
            if (source.Length != EndSize || source[0] != EndTag)
                return false;

            value = EndOfSpace;
            return true;
        }

        if (source.Length != FiniteSize || source[0] != FiniteTag)
            return false;

        value = BinaryPrimitives.ReadUInt64BigEndian(source[1..]);
        return true;
    }

    /// <summary>Writes only the encoded prefix. A failed write leaves the destination unchanged.</summary>
    /// <param name="destination">Buffer for the encoded boundary.</param>
    /// <param name="value">Boundary in the unsigned 64-bit keyspace or its exclusive end.</param>
    /// <param name="isFinalUpperBound">Whether the field must encode the exclusive end of the keyspace.</param>
    /// <param name="written">Encoded byte count, or zero on failure.</param>
    /// <returns>True if the boundary is valid for its position and fits in the buffer.</returns>
    internal static bool TryWrite(Span<byte> destination, UInt128 value, bool isFinalUpperBound, out int written)
    {
        written = 0;
        if (isFinalUpperBound)
        {
            if (value != EndOfSpace || destination.IsEmpty)
                return false;

            destination[0] = EndTag;
            written = EndSize;
            return true;
        }

        if (value >= EndOfSpace || destination.Length < FiniteSize)
            return false;

        destination[0] = FiniteTag;
        BinaryPrimitives.WriteUInt64BigEndian(destination[1..], (ulong)value);
        written = FiniteSize;
        return true;
    }
}
