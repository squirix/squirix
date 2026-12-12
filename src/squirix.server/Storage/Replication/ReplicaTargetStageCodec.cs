using System;
using System.Buffers;
using System.Diagnostics.CodeAnalysis;
using System.IO;
using System.Text;
using Squirix.Networking.Scurry;
using static Squirix.Server.Runtime.Contracts.HandoffFields;

namespace Squirix.Server.Storage.Replication;

/// <summary>Encodes target staging commands as distinct binary WAL entries.</summary>
internal static class ReplicaTargetStageCodec
{
    private const int MaximumEntryBytes = ImageChunkBytes + (32 * 1024);

    private static ReadOnlySpan<byte> Marker => "SQHT"u8;

    internal static bool HasMarker(ReadOnlySpan<byte> encoding) => encoding.StartsWith(Marker);

    internal static byte[] Encode(ReplicaTargetStageRecord record)
    {
        if (!record.HasShape())
            throw new InvalidDataException("Invalid target stage record.");

        var buffer = new ArrayBufferWriter<byte>();
        var writer = new WireWriter(buffer);
        writer.Raw(Marker);
        writer.Byte(byte.CreateChecked(record.Version));
        WriteGuid(ref writer, record.ClusterId);
        WritePosition(ref writer, record.Position);
        writer.Byte(record.Action switch
        {
            ReplicaTargetStageAction.Chunk => 1,
            ReplicaTargetStageAction.Seal => 2,
            ReplicaTargetStageAction.Abort => 3,
            ReplicaTargetStageAction.Activate => 4,
            ReplicaTargetStageAction.ReleaseSource => 5,
            ReplicaTargetStageAction.BeginPrecopy => 6,
            ReplicaTargetStageAction.PrecopyChunk => 7,
            ReplicaTargetStageAction.PrecopySeal => 8,
            _ => throw new InvalidDataException("Unknown target stage action."),
        });
        WriteIntent(ref writer, record.Intent);
        WriteOptionalPosition(ref writer, record.SourceFreeze);
        writer.Unsigned(ulong.CreateChecked(record.Sequence));
        writer.Bytes(record.Payload);
        writer.Text(record.Digest ?? string.Empty);
        writer.Unsigned(record.AbortIndex);
        if (record.FinishesImage)
        {
            writer.Unsigned(record.ActivationDecisionIndex);
            WritePosition(ref writer, record.SealedAt!.Value);
        }

        if (record.SourceImage)
            writer.Byte(1);

        return buffer.WrittenCount <= MaximumEntryBytes
            ? WireReader.CopyBytes(buffer.WrittenSpan)
            : throw new InvalidDataException("A target stage record exceeds the maximum encoded size.");
    }

    internal static bool TryDecode(ReadOnlySpan<byte> bytes, ulong index, ulong term, [NotNullWhen(true)] out ReplicaTargetStageRecord? record)
    {
        record = null;
        if (!HasMarker(bytes) || bytes.Length > MaximumEntryBytes)
            return false;

        try
        {
            var reader = new WireReader(bytes[Marker.Length..]);
            var decoded = new ReplicaTargetStageRecord(
                reader.Byte(),
                ReadGuid(ref reader),
                ReadPosition(ref reader),
                ReadAction(ref reader),
                ReadIntent(ref reader),
                ReadOptionalPosition(ref reader),
                int.CreateChecked(reader.Unsigned()),
                reader.Bytes(out _),
                ReadDigest(ref reader),
                reader.Unsigned());
            if (decoded.FinishesImage)
                decoded = decoded with { ActivationDecisionIndex = reader.Unsigned(), SealedAt = ReadPosition(ref reader) };

            if (reader.Remaining != 0)
            {
                if (reader.Byte() != 1)
                    return false;

                decoded = decoded with { SourceImage = true };
            }

            if (reader.Remaining != 0 || !decoded.HasShape() || index != decoded.Position.Index || (term != 0 && term != decoded.Position.Term))
                return false;

            record = decoded;
            return true;
        }
        catch (Exception error) when (error is InvalidDataException or DecoderFallbackException or OverflowException)
        {
            return false;
        }
    }

    private static string? ReadDigest(ref WireReader reader)
    {
        var text = reader.Text();
        return text.Length == 0 ? null : text;
    }

    private static ReplicaTargetStageAction ReadAction(ref WireReader reader) => reader.Byte() switch
    {
        1 => ReplicaTargetStageAction.Chunk,
        2 => ReplicaTargetStageAction.Seal,
        3 => ReplicaTargetStageAction.Abort,
        4 => ReplicaTargetStageAction.Activate,
        5 => ReplicaTargetStageAction.ReleaseSource,
        6 => ReplicaTargetStageAction.BeginPrecopy,
        7 => ReplicaTargetStageAction.PrecopyChunk,
        8 => ReplicaTargetStageAction.PrecopySeal,
        _ => throw new InvalidDataException("Unknown target stage action."),
    };
}
