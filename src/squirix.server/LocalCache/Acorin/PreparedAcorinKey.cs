using System;
using Squirix.Server.Core;

namespace Squirix.Server.LocalCache.Acorin;

/// <summary>Shares the encoded key and its backing-store hash for the lifetime of a lookup.</summary>
internal readonly ref struct PreparedAcorinKey
{
    internal PreparedAcorinKey(ReadOnlySpan<byte> bytes, ulong hash, ValueReadBuffer? destination)
    {
        Bytes = bytes;
        Hash = hash;
        Destination = destination;
    }

    internal ReadOnlySpan<byte> Bytes { get; }

    internal ValueReadBuffer? Destination { get; }

    internal ulong? Hash { get; }
}
