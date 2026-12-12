using System;
using System.Buffers;
using System.Runtime.InteropServices;
using System.Runtime.Intrinsics;
using System.Text.Unicode;

namespace Squirix.Transport.Wire;

/// <summary>Computes Redis Cluster slots from user keys.</summary>
internal static class RedisHashSlot
{
    internal const int Count = 16_384;
    internal const int MaxKeyLength = 1024;

    private const ushort SurrogateMask = 0xF800;
    private const ushort SurrogatePrefix = 0xD800;

    internal static int GetSlot(ReadOnlySpan<byte> key)
    {
        var open = key.IndexOf("{"u8[0]);
        if (open >= 0)
        {
            var tail = key[(open + 1)..];
            var close = tail.IndexOf("}"u8[0]);
            if (close > 0)
                key = tail[..close];
        }

        // CRC16/XMODEM, with initial zero and no final XOR.
        var crc = 0;
        foreach (var value in key)
        {
            crc ^= value << 8;
            for (var bit = 0; bit < 8; bit++)
                crc = ((crc << 1) ^ ((crc & 0x8000) == 0 ? 0 : 0x1021)) & 0xffff;
        }

        return crc & (Count - 1);
    }

    internal static int GetSlot(ReadOnlySpan<char> key)
    {
        if (key.Length > MaxKeyLength)
            throw new ArgumentOutOfRangeException(nameof(key));

        Span<byte> utf8 = stackalloc byte[key.Length * 3];
        return Utf8.FromUtf16(key, utf8, out _, out var bytesWritten, false) == OperationStatus.Done
            ? GetSlot(utf8[..bytesWritten])
            : throw new ArgumentException("Cache key contains invalid UTF-16.", nameof(key));
    }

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
