using System;
using System.IO;
using Squirix.Networking.Scurry;
using Squirix.Transport.Wire;

namespace Squirix.Server.Runtime.Contracts;

internal static class RangeBounds
{
    internal static void WriteBound(ref WireWriter writer, UInt128 value)
    {
        Span<byte> field = stackalloc byte[RangeBoundaryCodec.FiniteSize];
        if (!RangeBoundaryCodec.TryWrite(field, value, value == RangeBoundaryCodec.EndOfSpace, out var length))
            throw new InvalidDataException("Invalid rejection boundary.");

        writer.Raw(field[..length]);
    }

    internal static UInt128 ReadBound(ref WireReader reader)
    {
        Span<byte> bytes = stackalloc byte[RangeBoundaryCodec.FiniteSize];
        bytes[0] = reader.Byte();
        var size = bytes[0] == 1 ? RangeBoundaryCodec.EndSize : RangeBoundaryCodec.FiniteSize;
        for (var i = 1; i < size; i++)
            bytes[i] = reader.Byte();

        return RangeBoundaryCodec.TryRead(bytes[..size], size == RangeBoundaryCodec.EndSize, out var value)
            ? value
            : throw new InvalidDataException("Invalid rejection boundary.");
    }
}
