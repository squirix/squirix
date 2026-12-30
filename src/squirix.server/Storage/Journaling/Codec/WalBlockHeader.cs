using System;
using System.Buffers.Binary;
using System.IO;
using Squirix.Server.Utils;

namespace Squirix.Server.Storage.Journaling.Codec;

internal static class WalBlockHeader
{
    internal const int Size = 28;
    internal const int TrailerSize = 8;

    internal static ReadOnlySpan<byte> Segment => "SJRN\u0007"u8;

    internal static void Validate(ReadOnlySpan<byte> header, ulong expected)
    {
        Span<byte> start = stackalloc byte[12];
        WriteStart(start, expected);
        var matched = Math.Min(start.Length, header.Length);
        if (!header[..matched].SequenceEqual(start[..matched]))
            throw new InvalidDataException("Invalid WAL block signature or sequence.");

        if (header.Length <= 12)
            return;

        var maxCount = Convert.ToInt32(Math.Min(PreparedWalBlock.MaxRecords, ulong.MaxValue - expected));
        ValidateField(header[12..], 1, maxCount);
        if (header.Length <= 16)
            return;

        var count = BinaryPrimitives.ReadInt32LittleEndian(header[12..]);
        var limit = count == 1 ? JournalSegmentLimits.MaxFramePayloadBytes : PreparedWalBlock.MaxGroupBytes;
        ValidateField(header[16..], count * BinaryJournalCodec.FixedPrefixSize, limit);
        if (header.Length <= 24)
            return;

        Span<byte> checksum = stackalloc byte[4];
        BinaryPrimitives.WriteUInt32LittleEndian(checksum, Crc32C.Compute(header[..24]));
        if (!checksum.StartsWith(header[24..]))
            throw new InvalidDataException("Invalid WAL header checksum.");
    }

    internal static void Write(Span<byte> header, ulong first, int count, int length, uint checksum)
    {
        WriteStart(header, first);
        if (Convert.ToUInt64(count) > ulong.MaxValue - first)
            throw new InvalidDataException("WAL sequence exhausted.");

        BinaryPrimitives.WriteInt32LittleEndian(header[12..], count);
        BinaryPrimitives.WriteInt32LittleEndian(header[16..], length);
        BinaryPrimitives.WriteUInt32LittleEndian(header[20..], checksum);
        BinaryPrimitives.WriteUInt32LittleEndian(header[24..], Crc32C.Compute(header[..24]));
    }

    internal static void WriteTrailer(Span<byte> trailer, ReadOnlySpan<byte> header)
    {
        "DONE"u8.CopyTo(trailer);
        header[24..].CopyTo(trailer[4..]);
    }

    private static void ValidateField(ReadOnlySpan<byte> bytes, int minimum, int maximum)
    {
        // Even a short little-endian field must have at least one legal completion.
        var width = Math.Min(sizeof(int), bytes.Length);
        Span<byte> value = stackalloc byte[sizeof(int)];
        value.Clear();
        bytes[..width].CopyTo(value);
        long candidate = BinaryPrimitives.ReadUInt32LittleEndian(value);
        var step = 1L << (width * 8);
        if (candidate < minimum)
            candidate += ((minimum - candidate + step - 1) / step) * step;
        if (candidate > maximum)
            throw new InvalidDataException("Invalid WAL block count or length.");
    }

    private static void WriteStart(Span<byte> start, ulong first)
    {
        if (first is 0 or ulong.MaxValue)
            throw new InvalidDataException("Invalid WAL first sequence.");

        "SBLK"u8.CopyTo(start);
        BinaryPrimitives.WriteUInt64LittleEndian(start[4..], first);
    }
}
