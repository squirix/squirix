using System;
using System.Buffers;
using System.IO;
using System.Runtime.InteropServices;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Utils;

namespace Squirix.Server.Storage.Journaling.Codec;

/// <summary>One indivisible group. The caller retains any immutable entry tail through the write.</summary>
internal sealed class PreparedWalBlock
{
    internal const int MaxGroupBytes = 8 * 1024 * 1024;
    internal const int MaxRecords = 4096;

    private readonly uint _checksum;
    private ReadOnlyMemory<byte> _tail;
    private ReadOnlyMemory<byte> _prefix;
    private byte[]? _rented;

    private PreparedWalBlock(byte[] prefix, int used, ReadOnlyMemory<byte> tail, int retainedTail, int count, bool pooled)
    {
        _prefix = prefix.AsMemory(0, used);
        _rented = pooled ? prefix : null;
        RetainedBytes = prefix.Length + retainedTail;
        _tail = tail;
        Count = count;
        var crc = Crc32C.Append(Crc32C.InitialValue, _prefix.Span);
        _checksum = Crc32C.Finalize(Crc32C.Append(crc, tail.Span));
    }

    internal int Count { get; }

    internal int RetainedBytes { get; }

    internal int TotalLength => WalBlockHeader.Size + _prefix.Length + _tail.Length + WalBlockHeader.TrailerSize;

    internal static PreparedWalBlock Prepare(ReadOnlySpan<JournalRecord> records) =>
        Prepare(records, JournalSegmentLimits.MaxFramePayloadBytes, false, true);

    internal static PreparedWalBlock Prepare(ReadOnlySpan<JournalRecord> records, int bound, bool pooled, bool borrowTail)
    {
        if (records.Length is < 1 or > MaxRecords)
            throw new InvalidDataException("Invalid WAL group count.");

        var contexts = ArrayPool<EncodeContext>.Shared.Rent(records.Length);
        byte[]? rented = null;
        try
        {
            var length = Measure(records, contexts);
            if (length > bound)
                throw new InvalidDataException("WAL block exceeds its reservation.");

            var writer = borrowTail && records.Length == 1 && records[0].Operation == JournalOperationKind.Put
                ? records[0].PutPayload.Segmented
                : null;
            var tail = RetainTail(writer, out var retainedTail);
            var used = length - tail.Length;
            var prefix = pooled ? PayloadBuffer.Rent(used) : GC.AllocateUninitializedArray<byte>(used);
            if (pooled)
                rented = prefix;
            var offset = 0;
            for (var i = 0; i < records.Length; i++)
            {
                var body = prefix.AsSpan(offset, contexts[i].BodyLength - tail.Length);
                EncodeRecord(records[i], body, in contexts[i], tail.IsEmpty ? null : writer);
                offset += body.Length;
            }

            var block = new PreparedWalBlock(prefix, used, tail, retainedTail, records.Length, pooled);
            rented = null;
            return block;
        }
        finally
        {
            if (rented != null)
                PayloadBuffer.Release(rented);

            ArrayPool<EncodeContext>.Shared.ReturnCleared(contexts);
        }
    }

    internal void CopyTo(Span<byte> destination, ulong firstSequence)
    {
        var block = destination[..TotalLength];
        Seal(firstSequence, block[..WalBlockHeader.Size], block[^WalBlockHeader.TrailerSize..]);
        _prefix.Span.CopyTo(block[WalBlockHeader.Size..]);
        _tail.Span.CopyTo(block[(WalBlockHeader.Size + _prefix.Length)..]);
    }

    internal void Release()
    {
        var rented = System.Threading.Interlocked.Exchange(ref _rented, null);
        if (rented != null)
        {
            _prefix = default;
            _tail = default;
            PayloadBuffer.Release(rented);
        }
    }

    internal bool RequiresRoll(long used, long capacity)
    {
        var minimum = WalBlockHeader.Segment.Length;
        return used < minimum || used > capacity || TotalLength > capacity - minimum
            ? throw new InvalidDataException("WAL group cannot fit in the segment.")
            : TotalLength > capacity - used;
    }

    internal void WriteLarge(IJournalSegmentWriter file, long position, ulong firstSequence)
    {
        Span<byte> header = stackalloc byte[WalBlockHeader.Size];
        Span<byte> trailer = stackalloc byte[WalBlockHeader.TrailerSize];
        Seal(firstSequence, header, trailer);
        file.Write(header, position);
        position += header.Length;
        file.Write(_prefix.Span, position);
        position += _prefix.Length;
        if (!_tail.IsEmpty)
            file.Write(_tail.Span, position);
        file.Write(trailer, position + _tail.Length);
    }

    internal void WriteTo(Stream stream, ulong firstSequence)
    {
        Span<byte> header = stackalloc byte[WalBlockHeader.Size];
        Span<byte> trailer = stackalloc byte[WalBlockHeader.TrailerSize];
        Seal(firstSequence, header, trailer);
        stream.Write(header);
        stream.Write(_prefix.Span);
        if (!_tail.IsEmpty)
            stream.Write(_tail.Span);
        stream.Write(trailer);
    }

    private static ReadOnlyMemory<byte> RetainTail(ISegmentedJournalEntryWriter? writer, out int retained)
    {
        var tail = writer?.ImmutableTail ?? default;
        retained = tail.Length;
        if (tail.Length <= MaxGroupBytes || !MemoryMarshal.TryGetArray(tail, out var segment) || segment.Array == null)
            return tail;

        // Charge the entire backing array. Copy if the slice would exceed the twofold reservation.
        retained = segment.Array.Length;
        if (retained <= 2L * tail.Length)
            return tail;

        retained = 0;
        return default;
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

    private void Seal(ulong firstSequence, Span<byte> header, Span<byte> trailer)
    {
        ObjectDisposedException.ThrowIf(_prefix.IsEmpty, this);
        WalBlockHeader.Write(header, firstSequence, Count, _prefix.Length + _tail.Length, _checksum);
        WalBlockHeader.WriteTrailer(trailer, header);
    }
}
