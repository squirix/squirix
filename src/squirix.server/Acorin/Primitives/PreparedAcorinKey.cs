using System;

namespace Squirix.Server.Acorin.Primitives;

/// <summary>Shares the encoded key and its backing-store hash for the lifetime of a lookup.</summary>
internal readonly ref struct PreparedAcorinKey
{
    internal PreparedAcorinKey(ReadOnlySpan<byte> bytes, ulong hash, ReadBuffer? destination)
    {
        Bytes = bytes;
        Hash = hash;
        Destination = destination;
    }

    internal ReadOnlySpan<byte> Bytes { get; }

    internal ReadBuffer? Destination { get; }

    internal ulong? Hash { get; }
}
