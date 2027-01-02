using System;
using System.Buffers;
using System.Buffers.Binary;
using System.IO;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Journaling.Codec;
using Squirix.Server.Utils;

namespace Squirix.Server.Storage.Journaling.Read;

/// <summary>Read-only scan of a stable segment. Replay and scan consumers receive only verified groups.</summary>
internal static class WalBlockScanner
{
    internal static (ulong NextSequence, long ValidBytes, bool IncompleteTail) Scan(
        Stream stream, ulong expected, bool active, Action<JournalRecord[]> accept)
    {
        using var input = new WalInput(stream);
        return ScanCore(input, expected, active, false, accept, null);
    }

    internal static (ulong NextSequence, long ValidBytes, bool IncompleteTail) Validate(
        WalInput stream, ulong expected, bool active, Action<ulong, ulong> check, bool restoreMagic) =>
        ScanCore(stream, expected, active, restoreMagic, null, check);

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
        _ = ReadBlock(stream, expected, false, out var records);
        return records;
    }

    internal static int ReadRequired(
        WalInput stream, ulong expected, bool streamLarge, out JournalRecord[] records, Action<JournalRecord, WalEntryReader?>? stage = null)
    {
        // Only private scratch storage can consume bytes before the checksum and trailer pass.
        // Discard all staged rows if this read fails.
        var count = ReadBlock(stream, expected, streamLarge, out var decoded, stage);
        if (count == 0)
            throw new InvalidDataException("WAL group disappeared during recovery.");

        // A streamed entry advances the sequence without producing a materialized record.
        records = decoded ?? [];
        return count;
    }

    private static (ulong NextSequence, long ValidBytes, bool IncompleteTail) ScanCore(
        WalInput stream, ulong expected, bool active, bool restoreMagic, Action<JournalRecord[]>? accept, Action<ulong, ulong>? check)
    {
        ArgumentOutOfRangeException.ThrowIfZero(expected);
        long valid = 0;
        if (restoreMagic || ReadSegmentHeader(stream))
        {
            valid = stream.Position;
            while (valid < stream.Length)
            {
                var count = ReadBlock(stream, expected, accept == null, out var records);
                if (count == 0)
                    break;

                var next = expected + Convert.ToUInt64(count);
                check?.Invoke(expected, next - 1);
                accept?.Invoke(records!);
                expected = next;
                valid = stream.Position;
            }

            if (valid == stream.Length)
                return (expected, valid, false);
        }

        return active ? (expected, valid, true) : throw new InvalidDataException("Truncated sealed WAL segment.");
    }

    private static JournalRecord[] Decode(byte[] payload, ulong first, int count)
    {
        var records = new JournalRecord[count];
        var offset = 0;
        for (var i = 0; i < count; i++)
        {
            var length = ReadRecordLength(payload.AsSpan(offset), payload.Length - offset);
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

    private static int ReadBlock(
        WalInput stream, ulong expected, bool streamLarge, out JournalRecord[]? records, Action<JournalRecord, WalEntryReader?>? stage = null)
    {
        records = null;
        Span<byte> header = stackalloc byte[WalBlockHeader.Size];
        var bytes = ReadAvailable(stream, header);
        WalBlockHeader.Validate(bytes, expected);
        if (bytes.Length < header.Length)
            return 0;

        var count = BinaryPrimitives.ReadInt32LittleEndian(header[12..]);
        var length = BinaryPrimitives.ReadInt32LittleEndian(header[16..]);
        if (stream.Length - stream.Position < length)
            return 0;

        var checksum = BinaryPrimitives.ReadUInt32LittleEndian(header[20..]);
        if (streamLarge && count == 1 && length > PreparedWalBlock.MaxGroupBytes)
        {
            ValidateLargeRecord(stream, length, checksum, expected, stage);
        }
        else
        {
            var payload = GC.AllocateUninitializedArray<byte>(length);
            stream.ReadExactly(payload);
            if (Crc32C.Compute(payload) != checksum)
                throw new InvalidDataException("Invalid WAL payload checksum.");

            records = Decode(payload, expected, count);
        }

        if (ReadTrailer(stream, header))
            return count;

        records = null;
        return 0;
    }

    private static int ReadRecordLength(ReadOnlySpan<byte> prefix, int remaining)
    {
        if (prefix.Length < BinaryJournalCodec.FixedPrefixSize)
            throw new InvalidDataException("Missing WAL record.");

        var length = BinaryPrimitives.ReadInt32LittleEndian(prefix);
        return length >= BinaryJournalCodec.FixedPrefixSize && length <= remaining && BinaryPrimitives.ReadInt32LittleEndian(prefix[4..]) == ~length
            ? length
            : throw new InvalidDataException("Invalid WAL record boundary.");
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

    private static void ValidateLargeRecord(WalInput stream, int length, uint checksum, ulong expected, Action<JournalRecord, WalEntryReader?>? stage)
    {
        // Keep only the bounded record metadata until the entire payload passes its checksum.
        var buffer = ArrayPool<byte>.Shared.Rent(BinaryJournalCodec.MaxRecordPrefixSize);
        try
        {
            var prefix = buffer.AsSpan(0, BinaryJournalCodec.MaxRecordPrefixSize);
            stream.ReadExactly(prefix);
            if (ReadRecordLength(prefix, length) != length)
                throw new InvalidDataException("Trailing WAL payload bytes.");

            var record = BinaryJournalCodec.DecodePrefix(prefix, length, expected, out var offset);
            var first = buffer.AsMemory(offset, prefix.Length - offset);
            var reader = new WalEntryReader(stream, first, length - prefix.Length, Crc32C.Append(Crc32C.InitialValue, prefix));
            stage?.Invoke(record, reader);
            if (reader.Finish() != checksum)
                throw new InvalidDataException("Invalid WAL payload checksum.");
        }
        finally
        {
            ArrayPool<byte>.Shared.ReturnCleared(buffer);
        }
    }
}
