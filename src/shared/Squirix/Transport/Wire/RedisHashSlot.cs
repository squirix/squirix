using System;

namespace Squirix.Transport.Wire;

/// <summary>Computes Redis Cluster slots from user keys.</summary>
internal static class RedisHashSlot
{
    internal const int Count = 16_384;

#if SQUIRIX_SERVER
    internal static int GetSlot(ReadOnlySpan<byte> key) => Server.Acorin.Primitives.PreviewSlotHash.GetSlot(key);

    internal static int GetSlot(ReadOnlySpan<char> key) => Server.Acorin.Primitives.PreviewSlotHash.GetSlot(key);
#else
    internal static int GetSlot(ReadOnlySpan<byte> key) => PreviewSlotHash.GetSlot(key);

    internal static int GetSlot(ReadOnlySpan<char> key) => PreviewSlotHash.GetSlot(key);
#endif
}
