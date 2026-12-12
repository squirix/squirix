using System;
using System.Buffers.Binary;
using System.Security.Cryptography;

namespace Squirix.Transport.Wire;

/// <summary>Generates operation identifiers for mutating cache RPCs.</summary>
public static class RpcOperationIdentity
{
    private const int IdentityByteCount = 16;
    private const int BufferByteCount = 4096;

    /// <summary>
    /// Per-thread block of CSPRNG bytes filled in bulk, so most identifiers need no RNG call. Each UUIDv7 keeps 74 fresh random bits.
    /// The timestamp bounds first admission after receipt collection.
    /// </summary>
    [ThreadStatic]
    private static byte[]? _randomBuffer;

    /// <summary>Offset of the next unused byte in <see cref="_randomBuffer" />.</summary>
    [ThreadStatic]
    private static int _randomOffset;

    /// <summary>Creates a new UUIDv7 operation identifier for one logical mutation attempt.</summary>
    /// <returns>A 32-character lowercase hex identifier (UUID without hyphens).</returns>
    public static string New()
    {
        var buffer = _randomBuffer ??= new byte[BufferByteCount];
        var offset = _randomOffset;
        if (offset == 0 || offset + IdentityByteCount > BufferByteCount)
        {
            RandomNumberGenerator.Fill(buffer);
            offset = 0;
        }

        var bytes = buffer.AsSpan(offset, IdentityByteCount);
        var milliseconds = TimeProvider.System.GetUtcNow().ToUnixTimeMilliseconds();
        BinaryPrimitives.WriteUInt32BigEndian(bytes, uint.CreateChecked(milliseconds >> 16));
        BinaryPrimitives.WriteUInt16BigEndian(bytes[4..], ushort.CreateTruncating(milliseconds));
        bytes[6] = byte.CreateChecked((bytes[6] & 0x0f) | 0x70);
        bytes[8] = byte.CreateChecked((bytes[8] & 0x3f) | 0x80);
        var identity = Convert.ToHexStringLower(bytes);
        _randomOffset = offset + IdentityByteCount;
        return identity;
    }
}
