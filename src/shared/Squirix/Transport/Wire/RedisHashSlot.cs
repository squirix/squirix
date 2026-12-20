using System;
using System.Runtime.InteropServices;
using System.Runtime.Intrinsics;

namespace Squirix.Transport.Wire;

/// <summary>Computes Redis Cluster slots from user keys.</summary>
internal static class RedisHashSlot
{
    internal const int Count = 16_384;
    internal const int MaxKeyLength = 1024;

    private const ushort SurrogateMask = 0xF800;
    private const ushort SurrogatePrefix = 0xD800;

#if SQUIRIX_SERVER
    internal static int GetSlot(ReadOnlySpan<byte> key) => Server.Acorin.Primitives.PreviewSlotHash.GetSlot(key);

    internal static int GetSlot(ReadOnlySpan<char> key) => Server.Acorin.Primitives.PreviewSlotHash.GetSlot(key);
#else
    internal static int GetSlot(ReadOnlySpan<byte> key) => PreviewSlotHash.GetSlot(key);

    internal static int GetSlot(ReadOnlySpan<char> key) => PreviewSlotHash.GetSlot(key);
#endif

    internal static bool IsWellFormedUtf16(ReadOnlySpan<char> key)
    {
        // The last block may overlap a previously checked, surrogate-free block.
        return key.Length switch
        {
            var length when Vector256.IsHardwareAccelerated && length >= Vector256<ushort>.Count => Validate256(key),
            var length when Vector128.IsHardwareAccelerated && length >= Vector128<ushort>.Count => Validate128(key),
            _ => ValidatePairs(key),
        };
    }

    private static bool Validate256(ReadOnlySpan<char> key)
    {
        var units = MemoryMarshal.Cast<char, ushort>(key);
        var mask = Vector256.Create(SurrogateMask);
        var surrogate = Vector256.Create(SurrogatePrefix);
        var last = units.Length - Vector256<ushort>.Count;
        for (var offset = 0; offset < last; offset += Vector256<ushort>.Count)
        {
            if (Vector256.EqualsAny(Vector256.Create(units[offset..]) & mask, surrogate))
                return ValidatePairs(key[offset..]);
        }

        return !Vector256.EqualsAny(Vector256.Create(units[last..]) & mask, surrogate) || ValidatePairs(key[last..]);
    }

    private static bool Validate128(ReadOnlySpan<char> key)
    {
        var units = MemoryMarshal.Cast<char, ushort>(key);
        var mask = Vector128.Create(SurrogateMask);
        var surrogate = Vector128.Create(SurrogatePrefix);
        var last = units.Length - Vector128<ushort>.Count;
        for (var offset = 0; offset < last; offset += Vector128<ushort>.Count)
        {
            if (Vector128.EqualsAny(Vector128.Create(units[offset..]) & mask, surrogate))
                return ValidatePairs(key[offset..]);
        }

        return !Vector128.EqualsAny(Vector128.Create(units[last..]) & mask, surrogate) || ValidatePairs(key[last..]);
    }

    private static bool ValidatePairs(ReadOnlySpan<char> key)
    {
        var i = 0;
        while (i < key.Length)
        {
            var current = key[i++];
            if (!char.IsSurrogate(current))
                continue;

            if (i == key.Length || !char.IsSurrogatePair(current, key[i]))
                return false;

            i++;
        }

        return true;
    }
}
