using System;
using System.Buffers;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.IO;
using System.Text.Unicode;
using Squirix.Networking.Scurry;
using Squirix.Transport.Wire;

namespace Squirix.Server.Storage.Replication;

/// <summary>Retry section of the checksummed range snapshot. Keep complete operation receipts across geometry changes.</summary>
internal static class RangeRetryCheckpoint
{
    private const byte Version = 1;
    private const int Limit = GroupSnapshotStore.DefaultMaxSnapshotBytes;

    internal static byte[] Pack(ReadOnlySpan<RangeRejectionFloor> floors, IReadOnlyList<GroupIdempotencyRecord> receipts)
        => TryPack(floors, receipts, Limit) ?? throw new InvalidDataException("Oversized retry section.");

    internal static byte[]? TryPack(ReadOnlySpan<RangeRejectionFloor> floors, IReadOnlyList<GroupIdempotencyRecord> receipts, long maximumBytes)
    {
        if (!RangeRejectionFloor.IsOrdered(floors))
            throw new InvalidDataException("Invalid range rejection floors.");

        maximumBytes = Math.Min(Limit, maximumBytes);
        var buffer = new ArrayBufferWriter<byte>();
        var writer = new WireWriter(buffer);
        writer.Byte(Version);
        writer.ItemCount(floors.Length, Limit / 11);
        foreach (var floor in floors)
        {
            WriteBound(ref writer, floor.Start);
            WriteBound(ref writer, floor.End);
            writer.Signed(floor.Issued);
            if (writer.Written > maximumBytes)
                return null;
        }

        var identities = new HashSet<(string, string)>();
        writer.ItemCount(receipts.Count, Limit / 10);
        foreach (var record in receipts)
        {
            Validate(record, identities);
            if (Measure(in record) > maximumBytes - writer.Written)
                return null;
            WriteRecord(ref writer, in record);
        }

        return buffer.WrittenCount <= maximumBytes ? WireReader.CopyBytes(buffer.WrittenSpan) : null;
    }

    internal static int Measure(in GroupIdempotencyRecord record)
    {
        var writer = default(WireWriter);
        WriteRecord(ref writer, in record);
        return writer.Written;
    }

    // The frozen image starts with the fence frame and then a length-prefixed retry frame.
    // Only its header needs to fit the first chunk. Remaining receipt bytes may span many chunks.
    internal static bool TryMeasureImport(ReadOnlySpan<byte> chunk, out RangeReceiptBudget reservation)
    {
        reservation = default;
        if (chunk.Length < 8)
            return false;
        int fence = BinaryPrimitives.ReadInt32LittleEndian(chunk);
        if (fence <= 0 || fence > chunk.Length - 8)
            return false;

        int size = BinaryPrimitives.ReadInt32LittleEndian(chunk[(4 + fence)..]);
        if (size <= 0 || size > Limit)
            return false;
        var prefix = chunk[(8 + fence)..];
        prefix = prefix[..Math.Min(prefix.Length, size)];
        try
        {
            var reader = new WireReader(prefix);
            if (reader.Byte() != Version)
                return false;
            int floors = reader.ItemCount(reader.Remaining / 11);
            for (int i = 0; i < floors; i++)
            {
                _ = ReadBound(ref reader);
                _ = ReadBound(ref reader);
                _ = reader.Signed();
            }

            var count = reader.Unsigned();
            int bytes = size - (prefix.Length - reader.Remaining);
            if (count > (ulong)(bytes / 10) || (bytes == 0) != (count == 0))
                return false;
            reservation = new RangeReceiptBudget((int)count, bytes);
            return true;
        }
        catch (Exception error) when (error is InvalidDataException or ArgumentException or OverflowException)
        {
            return false;
        }
    }

    private static void WriteRecord(ref WireWriter writer, in GroupIdempotencyRecord record)
    {
        writer.Text(record.OperationScope);
        writer.OperationId(record.OperationId);
        writer.Bytes(record.OperationFingerprint);
        writer.Bytes(record.OutcomePayload);
        writer.Byte((byte)record.Kind);
        writer.Timestamp(record.CreatedUtc);
        writer.Timestamp(record.ResolvedUtc!.Value);
        writer.Unsigned(record.LogIndex);
        writer.Unsigned(record.Term);
        writer.Bytes(record.RoutingKey);
    }

    internal static bool TryUnpack(ReadOnlySpan<byte> image, out RangeRejectionFloor[] floors, out GroupIdempotencyRecord[] receipts)
    {
        floors = [];
        receipts = [];
        if (image.IsEmpty || image.Length > Limit)
            return false;

        try
        {
            var reader = new WireReader(image);
            if (reader.Byte() != Version)
                return false;

            var count = reader.ItemCount(reader.Remaining / 11);
            var intervals = new List<RangeRejectionFloor>();
            for (var i = 0; i < count; i++)
            {
                var start = ulong.CreateChecked(ReadBound(ref reader));
                intervals.Add(new RangeRejectionFloor(start, ReadBound(ref reader), reader.Signed()));
            }

            var coverage = intervals.ToArray();
            if (!RangeRejectionFloor.IsOrdered(coverage))
                return false;

            var identities = new HashSet<(string, string)>();
            var outcomes = new List<GroupIdempotencyRecord>();
            count = reader.ItemCount(reader.Remaining / 10);
            for (var i = 0; i < count; i++)
            {
                var record = new GroupIdempotencyRecord(
                    reader.Text(), reader.OperationId(), reader.Bytes(out _), reader.Bytes(out _),
                    (GroupRecordKind)reader.Byte(), reader.Timestamp(), reader.Timestamp(), reader.Unsigned(), reader.Unsigned())
                {
                    RoutingKey = reader.Bytes(out _),
                };
                Validate(record, identities);
                outcomes.Add(record);
            }

            if (reader.Remaining != 0)
                return false;

            floors = coverage;
            receipts = outcomes.ToArray();
            return true;
        }
        catch (Exception error) when (error is InvalidDataException or ArgumentException or OverflowException)
        {
            return false;
        }
    }

    private static void Validate(GroupIdempotencyRecord record, HashSet<(string, string)> identities)
    {
        if (string.IsNullOrWhiteSpace(record.OperationScope) || string.IsNullOrWhiteSpace(record.OperationId) ||
            record.OperationFingerprint.IsEmpty || record.IsUnresolved || record.LogIndex == 0 || record.Term == 0 ||
            record.Kind is not (GroupRecordKind.UserMutation or GroupRecordKind.Metadata or GroupRecordKind.Expiration) ||
            !identities.Add((record.OperationScope, record.OperationId)))
            throw new InvalidDataException("Invalid or duplicate operation receipt.");

        Span<char> text = stackalloc char[1024];
        if (Utf8.ToUtf16(record.RoutingKey.Span, text, out _, out int written, replaceInvalidSequences: false) != OperationStatus.Done ||
            text[..written].IsWhiteSpace())
            throw new InvalidDataException("Invalid receipt routing key.");

        foreach (var unit in text[..written])
        {
            if (char.IsControl(unit))
                throw new InvalidDataException("Invalid receipt routing key.");
        }
    }

    internal static void WriteBound(ref WireWriter writer, UInt128 value)
    {
        Span<byte> field = stackalloc byte[RangeBoundaryCodec.FiniteSize];
        if (!RangeBoundaryCodec.TryWrite(field, value, value == RangeBoundaryCodec.EndOfSpace, out var length))
            throw new InvalidDataException("Invalid rejection boundary.");

        writer.Raw(field[..length]);
    }

    internal static UInt128 ReadBound(ref WireReader reader)
    {
        Span<byte> bytes = stackalloc byte[RangeBoundaryCodec.FiniteSize];
        bytes[0] = reader.Byte();
        int size = bytes[0] == 1 ? RangeBoundaryCodec.EndSize : RangeBoundaryCodec.FiniteSize;
        for (int i = 1; i < size; i++)
            bytes[i] = reader.Byte();

        return RangeBoundaryCodec.TryRead(bytes[..size], size == RangeBoundaryCodec.EndSize, out var value)
            ? value
            : throw new InvalidDataException("Invalid rejection boundary.");
    }
}
