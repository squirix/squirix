using System;
using System.Buffers;
using System.Text.Unicode;

#if SQUIRIX_SERVER
namespace Squirix.Server.Acorin.Primitives;
#else
namespace Squirix.Transport.Wire;
#endif

/// <summary>Legacy preview only. Never use for a range descriptor.</summary>
internal static class PreviewSlotHash
{
    private const int Count = 16_384;
    private const int MaxKeyLength = 1024;

    internal static int GetSlot(ReadOnlySpan<char> key)
    {
        if (key.Length > MaxKeyLength)
            throw new ArgumentOutOfRangeException(nameof(key));

        Span<byte> utf8 = stackalloc byte[key.Length * 3];
        return Utf8.FromUtf16(key, utf8, out _, out var bytesWritten, false) == OperationStatus.Done
            ? GetSlot(utf8[..bytesWritten])
            : throw new ArgumentException("Cache key contains invalid UTF-16.", nameof(key));
    }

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
}
