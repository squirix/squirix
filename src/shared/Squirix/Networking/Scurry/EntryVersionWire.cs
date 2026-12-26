using System;
using System.Buffers.Binary;
using System.Buffers.Text;

namespace Squirix.Networking.Scurry;

/// <summary>The binary representation of an opaque cache entry version.</summary>
internal static class EntryVersionWire
{
    internal const int Size = 25;
    internal const byte Version = 1;

    internal static bool HasShape(ReadOnlySpan<byte> value) => value.Length == Size && value[0] == Version && new Guid(value.Slice(1, 16)) != Guid.Empty &&
                                                               BinaryPrimitives.ReadUInt64LittleEndian(value[17..]) != 0;

    internal static ReadOnlyMemory<byte> ParseToken(string token)
    {
        ArgumentNullException.ThrowIfNull(token);
        if (token.Length != Base64Url.GetEncodedLength(Size))
            return InvalidToken(nameof(token));

        var bytes = GC.AllocateUninitializedArray<byte>(Size);
        return Base64Url.TryDecodeFromChars(token, bytes, out var written) && HasShape(bytes.AsSpan(0, written)) ? bytes : InvalidToken(nameof(token));
    }

    internal static string ToToken(ReadOnlyMemory<byte> bytes) => Base64Url.EncodeToString(bytes.Span);

    private static ReadOnlyMemory<byte> InvalidToken(string parameter) => throw new ArgumentException("Invalid cache entry version.", parameter);
}
