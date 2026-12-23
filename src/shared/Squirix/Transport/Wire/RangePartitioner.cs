using System;
using System.Buffers;
using System.Text.Unicode;

namespace Squirix.Transport.Wire.Primitives;

/// <summary>Partitioner 1 hashes the complete strict UTF-8 key, independently of local storage hashing.</summary>
internal static class RangePartitioner
{
    internal const byte Version = 1;
    internal const int MaxKeyLength = 1024;

    internal static ulong Hash(ReadOnlySpan<char> key)
    {
        if (!IsValid(key))
            throw new ArgumentException("Invalid range key.", nameof(key));

        Span<byte> bytes = stackalloc byte[key.Length * 3];
        return Utf8.FromUtf16(key, bytes, out _, out var written, false) == OperationStatus.Done
            ? XxHash3.Compute(bytes[..written], 0)
            : throw new ArgumentException("Malformed UTF-16 key.", nameof(key));
    }

    internal static ulong HashUtf8(ReadOnlySpan<byte> bytes)
    {
        if (bytes.Length > MaxKeyLength * 3)
            throw new ArgumentOutOfRangeException(nameof(bytes));

        Span<char> key = stackalloc char[Math.Min(bytes.Length, MaxKeyLength)];
        return Utf8.ToUtf16(bytes, key, out _, out var written, false) == OperationStatus.Done && IsValid(key[..written])
            ? XxHash3.Compute(bytes, 0)
            : throw new ArgumentException("Invalid UTF-8 range key.", nameof(bytes));
    }

    private static bool IsValid(ReadOnlySpan<char> key)
    {
        if (key.Length is 0 or > MaxKeyLength || key.IsWhiteSpace())
            return false;

        foreach (var unit in key)
        {
            if (char.IsControl(unit))
                return false;
        }

        return true;
    }
}
