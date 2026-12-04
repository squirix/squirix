using System;
using System.Buffers;
using System.Collections.Immutable;
using System.Diagnostics.CodeAnalysis;
using System.IO;
using System.Text;
using Squirix.Server.Runtime.Contracts;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Codec;

namespace Squirix.Server.Storage.Replication;

/// <summary>Encodes source fence records and the compact checkpoint cut from committed source records.</summary>
internal static class ReplicaSourceHandoffCodec
{
    private const int MaximumEntryBytes = 64 * 1024;
    private const byte SnapshotVersion = 1;

    private static ReadOnlySpan<byte> Marker => "SQHF"u8;

    internal static bool HasMarker(ReadOnlySpan<byte> bytes) => bytes.StartsWith(Marker);

    internal static byte[] Encode(ReplicaSourceHandoffRecord record)
    {
        if (!record.HasShape())
            throw new InvalidDataException("Invalid source handoff record.");

        var buffer = new ArrayBufferWriter<byte>();
        var writer = new WireWriter(buffer);
        writer.Raw(Marker);
        writer.Byte(byte.CreateChecked(record.Version));
        WriteGuid(ref writer, record.ClusterId);
        WritePosition(ref writer, record.Position);
        writer.Byte(record.Action switch
        {
            ReplicaSourceHandoffAction.Freeze => 1,
            ReplicaSourceHandoffAction.Abort => 2,
            ReplicaSourceHandoffAction.Retire => 3,
            _ => throw new InvalidDataException("Unknown source handoff action."),
        });
        WriteIntent(ref writer, record.Intent);
        writer.Unsigned(record.DecisionIndex);
        WriteOptionalPosition(ref writer, record.Freeze);
        WriteOptionalPosition(ref writer, record.Ready);
        WriteOptionalPosition(ref writer, record.Activation);
        return buffer.WrittenCount <= MaximumEntryBytes
            ? WireReader.CopyBytes(buffer.WrittenSpan)
            : throw new InvalidDataException("A source handoff record exceeds the maximum encoded size.");
    }

    internal static bool TryDecode(ReadOnlySpan<byte> payload, ulong index, ulong term, [NotNullWhen(true)] out ReplicaSourceHandoffRecord? record)
    {
        record = null;
        if (!HasMarker(payload) || payload.Length > MaximumEntryBytes)
            return false;

        try
        {
            var reader = new WireReader(payload[Marker.Length..]);
            var decoded = new ReplicaSourceHandoffRecord(
                reader.Byte(),
                ReadGuid(ref reader),
                ReadPosition(ref reader),
                ReadAction(ref reader),
                ReadIntent(ref reader),
                reader.Unsigned(),
                ReadOptionalPosition(ref reader),
                ReadOptionalPosition(ref reader),
                ReadOptionalPosition(ref reader));
            if (reader.Remaining != 0 || !decoded.HasShape() || decoded.Position.Index != index || (term != 0 && decoded.Position.Term != term))
                return false;

            record = decoded;
            return true;
        }
        catch (Exception error) when (error is InvalidDataException or DecoderFallbackException or OverflowException)
        {
            return false;
        }
    }

    internal static byte[] Pack(ImmutableArray<ReplicaSourceHandoffSlot> slots)
    {
        var buffer = new ArrayBufferWriter<byte>();
        var writer = new WireWriter(buffer);
        writer.Byte(SnapshotVersion);
        writer.ItemCount(slots.Length, RedisHashSlot.Count);
        foreach (var slot in slots)
            WriteSlot(ref writer, slot);

        return WireReader.CopyBytes(buffer.WrittenSpan);
    }

    internal static bool TryUnpack(ReadOnlySpan<byte> image, string group, ulong index, ulong term, out ImmutableArray<ReplicaSourceHandoffSlot> slots)
    {
        slots = default;
        try
        {
            var reader = new WireReader(image);
            if (reader.Byte() != SnapshotVersion)
                return false;

            var count = reader.ItemCount(RedisHashSlot.Count);
            var result = ImmutableArray.CreateBuilder<ReplicaSourceHandoffSlot>(count);
            for (var offset = 0; offset < count; offset++)
                result.Add(ReadSlot(ref reader));

            slots = result.MoveToImmutable();
            return reader.Remaining == 0 && ReplicaSourceHandoffState.Validate(slots, group, index, term);
        }
        catch (Exception error) when (error is InvalidDataException or DecoderFallbackException or OverflowException)
        {
            return false;
        }
    }

    private static ReplicaSourceHandoffAction ReadAction(ref WireReader reader) => reader.Byte() switch
    {
        1 => ReplicaSourceHandoffAction.Freeze,
        2 => ReplicaSourceHandoffAction.Abort,
        3 => ReplicaSourceHandoffAction.Retire,
        _ => throw new InvalidDataException("Unknown source handoff action."),
    };

    private static void WriteGuid(ref WireWriter writer, Guid value)
    {
        Span<byte> bytes = stackalloc byte[16];
        _ = value.TryWriteBytes(bytes, true, out _);
        writer.Raw(bytes);
    }

    private static Guid ReadGuid(ref WireReader reader) => new(reader.ReadBytes(16, out _).Span, true);

    private static void WritePosition(ref WireWriter writer, HandoffLogPosition position)
    {
        writer.Unsigned(position.Index);
        writer.Unsigned(position.Term);
    }

    private static HandoffLogPosition ReadPosition(ref WireReader reader) => new(reader.Unsigned(), reader.Unsigned());

    private static void WriteOptionalPosition(ref WireWriter writer, HandoffLogPosition? position)
    {
        writer.Boolean(position != null);
        if (position is { } value)
            WritePosition(ref writer, value);
    }

    private static HandoffLogPosition? ReadOptionalPosition(ref WireReader reader) => reader.Boolean() ? ReadPosition(ref reader) : null;

    private static void WriteBoundary(ref WireWriter writer, HandoffBoundary? boundary)
    {
        writer.Boolean(boundary != null);
        if (boundary == null)
            return;

        writer.Text(boundary.Namespace);
        writer.Text(boundary.Key);
    }

    private static HandoffBoundary? ReadBoundary(ref WireReader reader) => reader.Boolean() ? new HandoffBoundary(reader.Text(), reader.Text()) : null;

    private static void WriteIntent(ref WireWriter writer, HandoffInterval intent)
    {
        writer.Unsigned(ulong.CreateChecked(intent.Slot));
        WriteGuid(ref writer, intent.Source);
        WriteGuid(ref writer, intent.Target);
        writer.Unsigned(intent.Epoch);
        writer.Unsigned(intent.ClaimIndex);
        writer.Unsigned(intent.AttemptIndex);
        WriteBoundary(ref writer, intent.Lower);
        WriteBoundary(ref writer, intent.Upper);
    }

    private static HandoffInterval ReadIntent(ref WireReader reader) => new(
        int.CreateChecked(reader.Unsigned()),
        ReadGuid(ref reader),
        ReadGuid(ref reader),
        reader.Unsigned(),
        reader.Unsigned(),
        reader.Unsigned(),
        ReadBoundary(ref reader),
        ReadBoundary(ref reader));

    private static void WriteSlot(ref WireWriter writer, ReplicaSourceHandoffSlot slot)
    {
        writer.Unsigned(ulong.CreateChecked(slot.Slot));
        writer.Unsigned(slot.Epoch);
        writer.Unsigned(slot.AttemptIndex);
        WritePosition(ref writer, slot.LastPosition);
        WriteBoundary(ref writer, slot.RetiredUpper);
        writer.Boolean(slot.RetiredAll);
        writer.Boolean(slot.Frozen != null);
        if (slot.Frozen is { } frozen)
        {
            WriteIntent(ref writer, frozen.Intent);
            WritePosition(ref writer, frozen.Position);
        }
    }

    private static ReplicaSourceHandoffSlot ReadSlot(ref WireReader reader) => new(
        int.CreateChecked(reader.Unsigned()),
        reader.Unsigned(),
        reader.Unsigned(),
        ReadPosition(ref reader),
        ReadBoundary(ref reader),
        reader.Boolean(),
        reader.Boolean() ? new ReplicaSourceHandoffFence(ReadIntent(ref reader), ReadPosition(ref reader)) : null);
}
