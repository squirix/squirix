using System;
using Squirix.Transport.Wire.Primitives;

namespace Squirix.Transport.Wire;

/// <summary>Computes Redis Cluster slots from user keys.</summary>
internal static class RedisHashSlot
{
    internal const int Count = 16_384;

    internal static int GetSlot(ReadOnlySpan<byte> key) => PreviewSlotHash.GetSlot(key);

    internal static int GetSlot(ReadOnlySpan<char> key) => PreviewSlotHash.GetSlot(key);
}
