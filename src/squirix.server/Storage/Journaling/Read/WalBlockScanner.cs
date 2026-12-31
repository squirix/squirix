using System;
using System.Buffers.Binary;
using System.IO;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Journaling.Codec;
using Squirix.Server.Utils;

namespace Squirix.Server.Storage.Journaling.Read;

/// <summary>Read-only scan of a stable segment. Only verified groups reach the callback.</summary>
internal static class WalBlockScanner
{
    internal static (ulong NextSequence, long ValidBytes, bool IncompleteTail) Scan(
        Stream stream, ulong expected, bool active, Action<JournalRecord[]> accept)
    {
        using var input = new WalInput(stream);
        return Scan(input, expected, active, accept);
    }

    internal static (ulong NextSequence, long ValidBytes, bool IncompleteTail) Scan(
        WalInput stream, ulong expected, bool active, Action<JournalRecord[]> accept, bool restoreMagic = false)
    {
        ArgumentOutOfRangeException.ThrowIfZero(expected);
        long valid = 0;
        if (restoreMagic || ReadSegmentHeader(stream))
        {
            valid = stream.Position;
            while (valid < stream.Length)
            {
                var records = ReadNext(stream, expected);
                if (records == null)
                    break;

                accept(records);
                expected += Convert.ToUInt64(records.Length);
                valid = stream.Position;
            }

            if (valid == stream.Length)
                return (expected, valid, false);
        }

        return active ? (expected, valid, true) : throw new InvalidDataException("Truncated sealed WAL segment.");
    }

    internal static bool ReadSegmentHeader(WalInput stream)
    {
        stream.Position = 0;
        Span<byte> header = stackalloc byte[WalBlockHeader.Segment.Length];
        var segment = ReadAvailable(stream, header);
        return WalBlockHeader.Segment.StartsWith(segment)
            ? segment.Length == header.Length
            : throw new InvalidDataException("Unsupported WAL segment signature or version.");
    }

    internal static JournalRecord[]? ReadNext(WalInput stream, ulong expected)
    {
        Span<byte> header = stackalloc byte[WalBlockHeader.Size];
        var bytes = ReadAvailable(stream, header);
        WalBlockHeader.Validate(bytes, expected);
        return bytes.Length < header.Length ? null : ReadGroup(stream, header, expected, BinaryPrimitives.ReadInt32LittleEndian(header[12..]));
    }

    private static JournalRecord[] Decode(byte[] payload, ulong first, int count)
    {
        var records = new JournalRecord[count];
        var offset = 0;
        for (var i = 0; i < count; i++)
        {
            var remaining = payload.AsSpan(offset);
            if (remaining.Length < BinaryJournalCodec.FixedPrefixSize)
                throw new InvalidDataException("Missing WAL record.");

            var length = BinaryPrimitives.ReadInt32LittleEndian(remaining);
            if (length < BinaryJournalCodec.FixedPrefixSize || length > remaining.Length ||
                BinaryPrimitives.ReadInt32LittleEndian(remaining[4..]) != ~length)
                throw new InvalidDataException("Invalid WAL record boundary.");

            records[i] = BinaryJournalCodec.DecodeBlockRecord(payload, offset, length, first + Convert.ToUInt64(i));
            offset += length;
        }

        return offset == payload.Length ? records : throw new InvalidDataException("Trailing WAL payload bytes.");
    }

    private static ReadOnlySpan<byte> ReadAvailable(WalInput stream, Span<byte> destination)
    {
        var bytes = destination[..Convert.ToInt32(Math.Min(destination.Length, stream.Length - stream.Position))];
        stream.ReadExactly(bytes);
        return bytes;
    }

    private static JournalRecord[]? ReadGroup(WalInput stream, ReadOnlySpan<byte> header, ulong expected, int count)
    {
        var length = BinaryPrimitives.ReadInt32LittleEndian(header[16..]);
        if (stream.Length - stream.Position < length)
            return null;

        var payload = GC.AllocateUninitializedArray<byte>(length);
        stream.ReadExactly(payload);
        if (Crc32C.Compute(payload) != BinaryPrimitives.ReadUInt32LittleEndian(header[20..]))
            throw new InvalidDataException("Invalid WAL payload checksum.");

        var records = Decode(payload, expected, count);
        return ReadTrailer(stream, header) ? records : null;
    }

    private static bool ReadTrailer(WalInput stream, ReadOnlySpan<byte> header)
    {
        Span<byte> expected = stackalloc byte[WalBlockHeader.TrailerSize];
        Span<byte> trailer = stackalloc byte[WalBlockHeader.TrailerSize];
        WalBlockHeader.WriteTrailer(expected, header);
        var bytes = ReadAvailable(stream, trailer);
        return expected.StartsWith(bytes)
            ? bytes.Length == expected.Length
            : throw new InvalidDataException("Invalid WAL completion trailer.");
    }
}
