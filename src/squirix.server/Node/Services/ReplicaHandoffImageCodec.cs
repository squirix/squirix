using System;
using System.Buffers.Binary;
using System.IO;
using System.Text.Unicode;
using Squirix.Networking.Scurry;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Storage.Journaling;
using Squirix.Server.Storage.Replication;
using Squirix.Server.Utils;

namespace Squirix.Server.Node.Services;

/// <summary>Frames cache values and retry outcomes so a logical record can span multiple committed chunks.</summary>
internal static class ReplicaHandoffImageCodec
{
    internal const int PrefixLength = sizeof(int);

    private const byte Entry = 1;
    private const byte Floor = 3;
    private const byte Outcome = 2;

    internal static int CheckedLength(int bytes) => bytes is > 0 and <= ReplicaTransferOptions.MessageBudgetBytes
        ? bytes
        : throw new InvalidDataException("Invalid interval image item length.");

    internal static ReplicaHandoffImageItem Decode(ReadOnlyMemory<byte> body)
    {
        var reader = new WireReader(body.Span, body);
        var kind = reader.Byte();
        if (kind == Floor)
        {
            var floor = reader.Signed();
            return floor is >= 0 and <= RangeRejectionFloor.MaximumIssued && reader.Remaining == 0
                ? new ReplicaHandoffImageItem(Floor: floor)
                : throw new InvalidDataException("Invalid interval operation floor.");
        }

        var cache = reader.Text();
        var key = reader.Bytes(out _);
        if (string.IsNullOrWhiteSpace(cache) || key.IsEmpty || !Utf8.IsValid(key.Span))
            throw new InvalidDataException("An interval image item has an invalid routing key.");

        var item = kind switch
        {
            Entry => new ReplicaHandoffImageItem(ReadEntry(ref reader, cache, key)),
            Outcome => new ReplicaHandoffImageItem(Outcome: ReadOutcome(ref reader, cache, key)),
            _ => throw new InvalidDataException("Unknown interval image item."),
        };
        return reader.Remaining == 0 ? item : throw new InvalidDataException("An interval image item has trailing data.");
    }

    internal static byte[] Encode(in ReplicaHandoffImageItem item)
    {
        var bytes = GC.AllocateUninitializedArray<byte>(MeasureBytes(in item));
        BinaryPrimitives.WriteInt32LittleEndian(bytes, bytes.Length - PrefixLength);
        var writer = new WireWriter(bytes.AsSpan(PrefixLength));
        Write(ref writer, in item);
        return bytes;
    }

    internal static int MeasureBytes(in ReplicaHandoffImageItem item)
    {
        var measure = default(WireWriter);
        Write(ref measure, in item);
        return CheckedLength(measure.Written) + PrefixLength;
    }

    private static ReplicaStateEntry ReadEntry(ref WireReader reader, string cache, ReadOnlyMemory<byte> key)
    {
        var payload = reader.Bytes(out _);
        var expiry = reader.Signed();
        return WireBounds.IsUtcTicks(expiry) && JournalEntryPayload.IsWellFormed(payload.Span)
            ? new ReplicaStateEntry(cache, key, payload, expiry)
            : throw new InvalidDataException("An interval image value or expiry is invalid.");
    }

    private static GroupIdempotencyRecord ReadOutcome(ref WireReader reader, string cache, ReadOnlyMemory<byte> key)
    {
        var operation = reader.OperationId();
        var fingerprint = reader.Bytes(out _);
        var outcome = reader.Bytes(out _);
        var kind = reader.Byte() switch
        {
            1 => GroupRecordKind.UserMutation,
            2 => GroupRecordKind.Metadata,
            _ => throw new InvalidDataException("This outcome kind cannot move."),
        };
        var created = reader.Timestamp();
        var resolved = reader.Timestamp();
        var sourceIndex = reader.Unsigned();
        var sourceTerm = reader.Unsigned();
        return string.IsNullOrWhiteSpace(operation) || fingerprint.IsEmpty || sourceIndex == 0 || sourceTerm == 0
            ? throw new InvalidDataException("An interval image outcome is invalid.")
            : new GroupIdempotencyRecord(cache, operation, fingerprint, outcome, kind, created, resolved, sourceIndex, sourceTerm)
            {
                RoutingKey = key,
            };
    }

    private static void Write(ref WireWriter writer, in ReplicaHandoffImageItem item)
    {
        if (item.Floor is { } floor)
        {
            if (item.Entry != null || item.Outcome != null || floor is < 0 or > RangeRejectionFloor.MaximumIssued)
                throw new InvalidDataException("Invalid interval operation floor.");

            writer.Byte(Floor);
            writer.Signed(floor);
            return;
        }

        if (item is { Entry: { } entry, Outcome: null })
        {
            writer.Byte(Entry);
            writer.Text(entry.CacheName);
            writer.Bytes(entry.Key);
            writer.Bytes(entry.Payload);
            writer.Signed(entry.ExpiresUtcTicks);
            return;
        }

        if (item.Outcome is not { } outcome || item.Entry != null || outcome.ResolvedUtc is not { } resolved)
            throw new InvalidDataException("An interval image item must hold a value or resolved outcome.");

        writer.Byte(Outcome);
        writer.Text(outcome.OperationScope);
        writer.Bytes(outcome.RoutingKey);
        writer.OperationId(outcome.OperationId);
        writer.Bytes(outcome.OperationFingerprint);
        writer.Bytes(outcome.OutcomePayload);
        writer.Byte(
            outcome.Kind switch
            {
                GroupRecordKind.UserMutation => 1,
                GroupRecordKind.Metadata => 2,
                _ => throw new InvalidDataException("This outcome kind cannot move."),
            });
        writer.Timestamp(outcome.CreatedUtc);
        writer.Timestamp(resolved);
        writer.Unsigned(outcome.LogIndex);
        writer.Unsigned(outcome.Term);
    }
}
