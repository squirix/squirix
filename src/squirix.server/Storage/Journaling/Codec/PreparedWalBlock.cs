using System;
using System.Buffers;
using System.Buffers.Binary;
using System.IO;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Utils;

namespace Squirix.Server.Storage.Journaling.Codec;

/// <summary>One indivisible group. The caller retains any immutable entry tail through the write.</summary>
internal sealed class PreparedWalBlock
{
    internal const int MaxGroupBytes = 8 * 1024 * 1024;
    internal const int MaxRecords = 4096;

    private readonly byte[] _prefix;
    private readonly ReadOnlyMemory<byte> _tail;
    private readonly uint _checksum;

    private PreparedWalBlock(byte[] prefix, ReadOnlyMemory<byte> tail, int count)
    {
        _prefix = prefix;
        _tail = tail;
        Count = count;
        var crc = Crc32C.Append(Crc32C.InitialValue, prefix);
        _checksum = Crc32C.Finalize(Crc32C.Append(crc, tail.Span));
    }

    internal int Count { get; }

    internal int TotalLength => WalBlockHeader.Size + _prefix.Length + _tail.Length + WalBlockHeader.TrailerSize;

    internal static PreparedWalBlock Prepare(ReadOnlySpan<JournalRecord> records)
    {
        if (records.Length is < 1 or > MaxRecords)
            throw new InvalidDataException("Invalid WAL group count.");

        var contexts = ArrayPool<EncodeContext>.Shared.Rent(records.Length);
        try
        {
            var length = Measure(records, contexts);
            var writer = records.Length == 1 && records[0].Operation == JournalOperationKind.Put
                ? records[0].PutPayload.Segmented
                : null;
            var tail = writer?.ImmutableTail ?? default;
            var prefix = GC.AllocateUninitializedArray<byte>(length - tail.Length);
            var offset = 0;
            for (var i = 0; i < records.Length; i++)
            {
                var body = prefix.AsSpan(offset, contexts[i].BodyLength - tail.Length);
                EncodeRecord(records[i], body, in contexts[i], tail.IsEmpty ? null : writer);
                offset += body.Length;
            }

            return new PreparedWalBlock(prefix, tail, records.Length);
        }
        finally
        {
            ArrayPool<EncodeContext>.Shared.Return(contexts);
        }
    }

    internal bool RequiresRoll(long used, long capacity)
    {
        var minimum = WalBlockHeader.Segment.Length;
        return used < minimum || used > capacity || TotalLength > capacity - minimum
            ? throw new InvalidDataException("WAL group cannot fit in the segment.")
            : TotalLength > capacity - used;
    }

    internal void WriteTo(Stream stream, ulong firstSequence)
    {
        Span<byte> header = stackalloc byte[WalBlockHeader.Size];
        Span<byte> trailer = stackalloc byte[WalBlockHeader.TrailerSize];
        WalBlockHeader.Write(header, firstSequence, Count, _prefix.Length + _tail.Length, _checksum);
        WalBlockHeader.WriteTrailer(trailer, header);
        stream.Write(header);
        stream.Write(_prefix);
        if (!_tail.IsEmpty)
            stream.Write(_tail.Span);
        stream.Write(trailer);
    }

    private static void EncodeRecord(JournalRecord record, Span<byte> body, in EncodeContext context, ISegmentedJournalEntryWriter? writer)
    {
        if (writer == null)
        {
            if (BinaryJournalCodec.Encode(record, body, in context) != body.Length)
                throw new InvalidDataException("Incorrect WAL record size.");
        }
        else
        {
            var offset = BinaryJournalCodec.EncodePutPrefix(record, body, in context);
            if (writer.WritePrefix(body[offset..]) != body.Length - offset)
                throw new InvalidDataException("Incorrect WAL entry prefix size.");
        }

        // Sequence is implicit in block order. Reuse the sequence slot without changing the source.
        BinaryPrimitives.WriteInt32LittleEndian(body, context.BodyLength);
        BinaryPrimitives.WriteInt32LittleEndian(body[4..], ~context.BodyLength);
    }

    private static int Measure(ReadOnlySpan<JournalRecord> records, Span<EncodeContext> contexts)
    {
        var limit = records.Length == 1 ? JournalSegmentLimits.MaxFramePayloadBytes : MaxGroupBytes;
        var total = 0;
        for (var i = 0; i < records.Length; i++)
        {
            var context = BinaryJournalCodec.PrepareEncode(records[i]);
            if (context.KeyNamespaceLength > ushort.MaxValue || context.KeyLength > ushort.MaxValue ||
                context.PayloadUtf8Length < 0 || context.PayloadUtf8Length > limit ||
                context.BodyLength > limit - total || !WireBounds.IsUnixMilliseconds(records[i].UnixMs))
                throw new InvalidDataException("Invalid WAL record or group size.");

            contexts[i] = context;
            total += context.BodyLength;
        }

        return total;
    }
}
