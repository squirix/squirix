using System;
using System.Buffers;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.IO;
using System.Text.Unicode;
using Squirix.Networking.Scurry;
using Squirix.Server.Runtime.Contracts;

namespace Squirix.Server.Storage.Replication;

/// <summary>Retry section of the checksummed range snapshot. Keep complete operation receipts across geometry changes.</summary>
internal static class RangeRetryCheckpoint
{
    private const int HeaderSize = 1 + (4 * sizeof(int));
    private const int Limit = GroupSnapshotStore.DefaultMaxSnapshotBytes;
    private const byte Version = 2;

    internal static int Measure(in GroupIdempotencyRecord record)
    {
        var writer = default(WireWriter);
        WriteRecord(ref writer, in record);
        return writer.Written;
    }

    internal static byte[] Pack(ReadOnlySpan<RangeRejectionFloor> floors, IReadOnlyList<GroupIdempotencyRecord> receipts) =>
        PackWithinBudget(floors, receipts, Limit) is { } packed ? packed : throw new InvalidDataException("Oversized retry section.");

    internal static byte[]? PackWithinBudget(ReadOnlySpan<RangeRejectionFloor> floors, IReadOnlyList<GroupIdempotencyRecord> receipts, long maximumBytes)
    {
        if (!RangeRejectionFloor.IsOrdered(floors))
            throw new InvalidDataException("Invalid range rejection floors.");

        if (maximumBytes < HeaderSize)
            return null;
        maximumBytes = Math.Min(Limit, maximumBytes) - HeaderSize;
        var buffer = new ArrayBufferWriter<byte>();
        buffer.GetSpan(HeaderSize)[..HeaderSize].Clear();
        buffer.Advance(HeaderSize);
        var writer = new WireWriter(buffer);
        foreach (var floor in floors)
        {
            WriteBound(ref writer, floor.Start);
            WriteBound(ref writer, floor.End);
            writer.Signed(floor.Issued);
            if (writer.Written > maximumBytes)
                return null;
        }

        var floorBytes = writer.Written;
        var identities = new HashSet<(string Scope, string Id)>();
        for (var i = 0; i < receipts.Count; i++)
        {
            var record = receipts[i];
            Validate(in record, identities);
            if (Measure(in record) > maximumBytes - writer.Written)
                return null;
            WriteRecord(ref writer, in record);
        }

        var result = WireReader.CopyBytes(buffer.WrittenSpan);
        result[0] = Version;
        BinaryPrimitives.WriteInt32LittleEndian(result.AsSpan(1), floors.Length);
        BinaryPrimitives.WriteInt32LittleEndian(result.AsSpan(5), floorBytes);
        BinaryPrimitives.WriteInt32LittleEndian(result.AsSpan(9), receipts.Count);
        BinaryPrimitives.WriteInt32LittleEndian(result.AsSpan(13), writer.Written - floorBytes);
        return result;
    }

    internal static UInt128 ReadBound(ref WireReader reader) => RangeBounds.ReadBound(ref reader);

    /// <summary>
    /// The frozen image starts with the fence frame and then a length-prefixed retry frame.
    /// Both the ordered floor table and the receipts can span several chunks.
    /// </summary>
    /// <param name="chunk">The encoded fragment of the transfer.</param>
    /// <param name="reservation">The reservation for this transition.</param>
    /// <returns>Whether the import size was established.</returns>
    internal static bool TryMeasureImport(ReadOnlySpan<byte> chunk, out RangeReceiptBudget reservation) => TryMeasureImport(chunk, out reservation, out _, out _);

    internal static bool TryMeasureImport(ReadOnlySpan<byte> chunk, out RangeReceiptBudget reservation, out int offset, out int size)
    {
        reservation = default;
        offset = 0;
        size = 0;
        if (chunk.Length < 8)
            return false;
        var fence = BinaryPrimitives.ReadInt32LittleEndian(chunk);
        if (fence <= 0 || fence > chunk.Length - 8)
            return false;

        offset = 8 + fence;
        size = BinaryPrimitives.ReadInt32LittleEndian(chunk[(4 + fence)..]);
        if (!TryHeader(chunk[offset..], size, out _, out _, out var budget))
            return false;
        reservation = budget;
        return true;
    }

    internal static bool TryUnpack(ReadOnlySpan<byte> image, out RangeRejectionFloor[] floors, out GroupIdempotencyRecord[] receipts)
    {
        floors = [];
        receipts = [];
        if (!TryHeader(image, image.Length, out var count, out var floorBytes, out var budget))
            return false;

        try
        {
            var reader = new WireReader(image.Slice(HeaderSize, floorBytes));
            var intervals = new List<RangeRejectionFloor>();
            for (var i = 0; i < count; i++)
            {
                var start = ulong.CreateChecked(ReadBound(ref reader));
                intervals.Add(new RangeRejectionFloor(start, ReadBound(ref reader), reader.Signed()));
            }

            RangeRejectionFloor[] coverage = [.. intervals];
            if (reader.Remaining != 0 || !RangeRejectionFloor.IsOrdered(coverage))
                return false;

            var identities = new HashSet<(string Scope, string Id)>();
            var outcomes = new List<GroupIdempotencyRecord>();
            reader = new WireReader(image[(HeaderSize + floorBytes)..]);
            for (var i = 0; i < budget.Count; i++)
            {
                var record = new GroupIdempotencyRecord(
                    reader.Text(),
                    reader.OperationId(),
                    reader.Bytes(out _),
                    reader.Bytes(out _),
                    ReadKind(reader.Byte()),
                    reader.Timestamp(),
                    reader.Timestamp(),
                    reader.Unsigned(),
                    reader.Unsigned())
                {
                    RoutingKey = reader.Bytes(out _),
                };
                Validate(in record, identities);
                outcomes.Add(record);
            }

            if (reader.Remaining != 0)
                return false;

            floors = coverage;
            receipts = [.. outcomes];
            return true;
        }
        catch (Exception error) when (error is InvalidDataException or ArgumentException or OverflowException)
        {
            return false;
        }
    }

    internal static void WriteBound(ref WireWriter writer, UInt128 value) => RangeBounds.WriteBound(ref writer, value);

    private static GroupRecordKind ReadKind(byte kind) => kind switch
    {
        1 => GroupRecordKind.UserMutation,
        2 => GroupRecordKind.Expiration,
        3 => GroupRecordKind.Metadata,
        _ => throw new InvalidDataException("Invalid operation receipt kind."),
    };

    private static bool TryHeader(ReadOnlySpan<byte> prefix, int size, out int floors, out int floorBytes, out RangeReceiptBudget budget)
    {
        floors = 0;
        floorBytes = 0;
        budget = default;
        if (size < HeaderSize || size > Limit || prefix.Length < HeaderSize || prefix[0] != Version)
            return false;

        floors = BinaryPrimitives.ReadInt32LittleEndian(prefix[1..]);
        floorBytes = BinaryPrimitives.ReadInt32LittleEndian(prefix[5..]);
        var count = BinaryPrimitives.ReadInt32LittleEndian(prefix[9..]);
        var bytes = BinaryPrimitives.ReadInt32LittleEndian(prefix[13..]);

        // Only the final upper bound can use the one-byte end marker. A signed 48-bit
        // millisecond threshold takes at most seven bytes on the wire.
        if (floors < 0 || floorBytes < 0 || count < 0 || bytes < 0 || long.CreateChecked(floorBytes) + bytes != size - HeaderSize || floorBytes < (19L * floors) - 8 ||
            floorBytes > 25L * floors || count > bytes / 10 || count == 0 != (bytes == 0))
            return false;

        budget = new RangeReceiptBudget(count, bytes);
        return true;
    }

    private static void Validate(in GroupIdempotencyRecord record, HashSet<(string Scope, string Id)> identities)
    {
        if (string.IsNullOrWhiteSpace(record.OperationScope) || string.IsNullOrWhiteSpace(record.OperationId) || record.OperationFingerprint.IsEmpty || record.IsUnresolved ||
            record.LogIndex == 0 || record.Term == 0 || record.Kind is not (GroupRecordKind.UserMutation or GroupRecordKind.Metadata or GroupRecordKind.Expiration) ||
            !identities.Add((record.OperationScope, record.OperationId)))
            throw new InvalidDataException("Invalid or duplicate operation receipt.");

        Span<char> text = stackalloc char[1024];
        if (Utf8.ToUtf16(record.RoutingKey.Span, text, out _, out var written, false) != OperationStatus.Done || text[..written].IsWhiteSpace())
            throw new InvalidDataException("Invalid receipt routing key.");

        foreach (var unit in text[..written])
        {
            if (char.IsControl(unit))
                throw new InvalidDataException("Invalid receipt routing key.");
        }
    }

    private static void WriteRecord(ref WireWriter writer, in GroupIdempotencyRecord record)
    {
        writer.Text(record.OperationScope);
        writer.OperationId(record.OperationId);
        writer.Bytes(record.OperationFingerprint);
        writer.Bytes(record.OutcomePayload);
        writer.Byte(
            record.Kind switch
            {
                GroupRecordKind.UserMutation => 1,
                GroupRecordKind.Expiration => 2,
                GroupRecordKind.Metadata => 3,
                _ => throw new InvalidDataException("Invalid operation receipt kind."),
            });
        writer.Timestamp(record.CreatedUtc);
        writer.Timestamp(record.ResolvedUtc!.Value);
        writer.Unsigned(record.LogIndex);
        writer.Unsigned(record.Term);
        writer.Bytes(record.RoutingKey);
    }
}
