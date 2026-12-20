using System;
using System.Buffers.Binary;
using System.Numerics;
using System.Runtime.CompilerServices;

#if SQUIRIX_SERVER
namespace Squirix.Server.Acorin.Primitives;
#else
namespace Squirix.Transport.Wire;
#endif

/// <summary>Computes the seeded 64-bit digest specified by XXH3.</summary>
/// <remarks>The default secret is defined by the <see href="https://github.com/Cyan4973/xxHash/blob/dev/doc/xxhash_spec.md">XXH3 format specification</see>.</remarks>
internal static class XxHash3
{
    private const ulong Prime1 = 0x9E37_79B1_85EB_CA87;
    private const ulong Prime2 = 0xC2B2_AE3D_27D4_EB4F;
    private const ulong Prime3 = 0x1656_67B1_9E37_79F9;
    private const ulong Prime4 = 0x85EB_CA77_C2B2_AE63;
    private const ulong Prime5 = 0x27D4_EB2F_1656_67C5;
    private const int StripeSize = 64;
    private const int BlockSize = 1024;
    private const int SecretSize = 192;

    private static ReadOnlySpan<byte> Secret =>
    [
        0xb8, 0xfe, 0x6c, 0x39, 0x23, 0xa4, 0x4b, 0xbe, 0x7c, 0x01, 0x81, 0x2c, 0xf7, 0x21, 0xad, 0x1c,
        0xde, 0xd4, 0x6d, 0xe9, 0x83, 0x90, 0x97, 0xdb, 0x72, 0x40, 0xa4, 0xa4, 0xb7, 0xb3, 0x67, 0x1f,
        0xcb, 0x79, 0xe6, 0x4e, 0xcc, 0xc0, 0xe5, 0x78, 0x82, 0x5a, 0xd0, 0x7d, 0xcc, 0xff, 0x72, 0x21,
        0xb8, 0x08, 0x46, 0x74, 0xf7, 0x43, 0x24, 0x8e, 0xe0, 0x35, 0x90, 0xe6, 0x81, 0x3a, 0x26, 0x4c,
        0x3c, 0x28, 0x52, 0xbb, 0x91, 0xc3, 0x00, 0xcb, 0x88, 0xd0, 0x65, 0x8b, 0x1b, 0x53, 0x2e, 0xa3,
        0x71, 0x64, 0x48, 0x97, 0xa2, 0x0d, 0xf9, 0x4e, 0x38, 0x19, 0xef, 0x46, 0xa9, 0xde, 0xac, 0xd8,
        0xa8, 0xfa, 0x76, 0x3f, 0xe3, 0x9c, 0x34, 0x3f, 0xf9, 0xdc, 0xbb, 0xc7, 0xc7, 0x0b, 0x4f, 0x1d,
        0x8a, 0x51, 0xe0, 0x4b, 0xcd, 0xb4, 0x59, 0x31, 0xc8, 0x9f, 0x7e, 0xc9, 0xd9, 0x78, 0x73, 0x64,
        0xea, 0xc5, 0xac, 0x83, 0x34, 0xd3, 0xeb, 0xc3, 0xc5, 0x81, 0xa0, 0xff, 0xfa, 0x13, 0x63, 0xeb,
        0x17, 0x0d, 0xdd, 0x51, 0xb7, 0xf0, 0xda, 0x49, 0xd3, 0x16, 0x55, 0x26, 0x29, 0xd4, 0x68, 0x9e,
        0x2b, 0x16, 0xbe, 0x58, 0x7d, 0x47, 0xa1, 0xfc, 0x8f, 0xf8, 0xb8, 0xd1, 0x7a, 0xd0, 0x31, 0xce,
        0x45, 0xcb, 0x3a, 0x8f, 0x95, 0x16, 0x04, 0x28, 0xaf, 0xd7, 0xfb, 0xca, 0xbb, 0x4b, 0x40, 0x7e,
    ];

    internal static ulong Compute(ReadOnlySpan<byte> key, ulong seed) => key.Length switch
    {
        0 => FinishSmall(seed ^ SecretDifference(56)),
        <= 3 => HashTiny(key, seed),
        <= 8 => HashWord(key, seed),
        <= 16 => HashPair(key, seed),
        <= 128 => HashMedium(key, seed),
        <= 240 => HashExtended(key, seed),
        _ => HashLong(key, seed),
    };

    private static ulong HashTiny(ReadOnlySpan<byte> key, ulong seed)
    {
        ulong last = key[^1], first = key[0], middle = key[key.Length / 2];
        var packed = last | (ulong.CreateTruncating(key.Length) << 8) | (first << 16) | (middle << 24);
        var mask = BinaryPrimitives.ReadUInt32LittleEndian(Secret) ^ BinaryPrimitives.ReadUInt32LittleEndian(Secret[4..]);
        return FinishSmall(packed ^ unchecked(mask + seed));
    }

    private static ulong HashWord(ReadOnlySpan<byte> key, ulong seed)
    {
        const ulong multiplier = 0x9FB2_1C65_1E98_DF25;
        ulong head = BinaryPrimitives.ReadUInt32LittleEndian(key);
        ulong tail = BinaryPrimitives.ReadUInt32LittleEndian(key[^4..]);
        ulong reversedSeed = BinaryPrimitives.ReverseEndianness(uint.CreateTruncating(seed));
        var seedMask = seed ^ (reversedSeed << 32);
        var word = (head << 32) | tail;
        var mixed = word ^ unchecked(SecretDifference(8) - seedMask);
        mixed = unchecked((mixed ^ BitOperations.RotateLeft(mixed, 24) ^ BitOperations.RotateLeft(mixed, 49)) * multiplier);
        mixed = unchecked((mixed ^ ((mixed >> 35) + ulong.CreateTruncating(key.Length))) * multiplier);
        return mixed ^ (mixed >> 28);
    }

    private static ulong HashPair(ReadOnlySpan<byte> key, ulong seed)
    {
        var head = ReadWord(key) ^ unchecked(SecretDifference(24) + seed);
        var tail = ReadWord(key[^8..]) ^ unchecked(SecretDifference(40) - seed);
        return Finish(unchecked(ulong.CreateTruncating(key.Length) + BinaryPrimitives.ReverseEndianness(head) + tail + FoldProduct(head, tail)));
    }

    private static ulong HashMedium(ReadOnlySpan<byte> key, ulong seed)
    {
        var result = unchecked(ulong.CreateTruncating(key.Length) * Prime1);
        var pairs = (key.Length + 31) / 32;
        for (var pair = 0; pair < pairs; pair++)
        {
            var inputOffset = pair * 16;
            var secretOffset = pair * 32;
            result = unchecked(result + MixPair(key[inputOffset..], Secret[secretOffset..], seed));
            result = unchecked(result + MixPair(key[(key.Length - 16 - inputOffset)..], Secret[(secretOffset + 16)..], seed));
        }

        return Finish(result);
    }

    private static ulong HashExtended(ReadOnlySpan<byte> key, ulong seed)
    {
        var leading = unchecked((ulong.CreateTruncating(key.Length) * Prime1) + MixSequence(key[..128], Secret, seed));
        var trailing = MixSequence(key[128..], Secret[3..], seed);
        return Finish(unchecked(Finish(leading) + trailing + MixPair(key[^16..], Secret[119..], seed)));
    }

    private static ulong MixSequence(ReadOnlySpan<byte> key, ReadOnlySpan<byte> secret, ulong seed)
    {
        ulong total = 0;
        for (var offset = 0; offset <= key.Length - 16; offset += 16)
            total = unchecked(total + MixPair(key[offset..], secret[offset..], seed));
        return total;
    }

    private static ulong HashLong(ReadOnlySpan<byte> key, ulong seed)
    {
        if (seed == 0)
            return HashStripes(key, Secret);

        Span<byte> seededSecret = stackalloc byte[SecretSize];
        for (var offset = 0; offset < seededSecret.Length; offset += 16)
        {
            BinaryPrimitives.WriteUInt64LittleEndian(seededSecret[offset..], unchecked(ReadWord(Secret[offset..]) + seed));
            BinaryPrimitives.WriteUInt64LittleEndian(seededSecret[(offset + 8)..], unchecked(ReadWord(Secret[(offset + 8)..]) - seed));
        }

        return HashStripes(key, seededSecret);
    }

    private static ulong HashStripes(ReadOnlySpan<byte> key, ReadOnlySpan<byte> secret)
    {
        Span<ulong> lanes = [0xC2B2_AE3D, Prime1, Prime2, Prime3, Prime4, 0x85EB_CA77, Prime5, 0x9E37_79B1];
        var rest = key;
        while (rest.Length > BlockSize)
        {
            AddStripes(lanes, rest[..BlockSize], secret);
            Scramble(lanes, secret[^StripeSize..]);
            rest = rest[BlockSize..];
        }

        var normalLength = ((rest.Length - 1) / StripeSize) * StripeSize;
        AddStripes(lanes, rest[..normalLength], secret);
        AddStripe(lanes, key[^StripeSize..], secret[^71..]);

        var result = unchecked(ulong.CreateTruncating(key.Length) * Prime1);
        for (var i = 0; i < lanes.Length; i += 2)
        {
            var offset = 11 + (i * sizeof(ulong));
            var left = lanes[i] ^ ReadWord(secret[offset..]);
            var right = lanes[i + 1] ^ ReadWord(secret[(offset + sizeof(ulong))..]);
            result = unchecked(result + FoldProduct(left, right));
        }

        return Finish(result);
    }

    private static void AddStripes(Span<ulong> lanes, ReadOnlySpan<byte> block, ReadOnlySpan<byte> secret)
    {
        var secretOffset = 0;
        for (var offset = 0; offset < block.Length; offset += StripeSize)
        {
            AddStripe(lanes, block[offset..], secret[secretOffset..]);
            secretOffset += sizeof(ulong);
        }
    }

    private static void AddStripe(Span<ulong> lanes, ReadOnlySpan<byte> data, ReadOnlySpan<byte> secret)
    {
        for (var lane = 0; lane < lanes.Length; lane += 2)
        {
            var offset = lane * sizeof(ulong);
            var first = ReadWord(data[offset..]);
            var second = ReadWord(data[(offset + sizeof(ulong))..]);
            var keyedFirst = first ^ ReadWord(secret[offset..]);
            var keyedSecond = second ^ ReadWord(secret[(offset + sizeof(ulong))..]);
            lanes[lane] = unchecked(lanes[lane] + second + MultiplyHalves(keyedFirst));
            lanes[lane + 1] = unchecked(lanes[lane + 1] + first + MultiplyHalves(keyedSecond));
        }
    }

    private static void Scramble(Span<ulong> lanes, ReadOnlySpan<byte> secret)
    {
        for (var lane = 0; lane < lanes.Length; lane++)
        {
            var value = lanes[lane];
            lanes[lane] = unchecked((value ^ (value >> 47) ^ ReadWord(secret[(lane * sizeof(ulong))..])) * 0x9E37_79B1UL);
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static ulong MixPair(ReadOnlySpan<byte> data, ReadOnlySpan<byte> secret, ulong seed) =>
        FoldProduct(ReadWord(data) ^ unchecked(ReadWord(secret) + seed), ReadWord(data[8..]) ^ unchecked(ReadWord(secret[8..]) - seed));

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static ulong FoldProduct(ulong left, ulong right)
    {
        var high = Math.BigMul(left, right, out var low);
        return high ^ low;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static ulong MultiplyHalves(ulong word) => ulong.CreateTruncating(uint.CreateTruncating(word)) * (word >> 32);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static ulong ReadWord(ReadOnlySpan<byte> value) => BinaryPrimitives.ReadUInt64LittleEndian(value);

    private static ulong SecretDifference(int offset) => ReadWord(Secret[offset..]) ^ ReadWord(Secret[(offset + 8)..]);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static ulong Finish(ulong value)
    {
        var mixed = unchecked((value ^ (value >> 37)) * 0x1656_6791_9E37_79F9UL);
        return mixed ^ (mixed >> 32);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static ulong FinishSmall(ulong value)
    {
        var mixed = unchecked((value ^ (value >> 33)) * Prime2);
        mixed = unchecked((mixed ^ (mixed >> 29)) * Prime3);
        return mixed ^ (mixed >> 32);
    }
}
