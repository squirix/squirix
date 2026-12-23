using System;
using System.Buffers;
using System.Buffers.Binary;
using System.IO;
using Squirix.Networking.Scurry;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Primitives;
using static Squirix.Server.Runtime.Contracts.HandoffFields;

namespace Squirix.Server.Cluster.Replication;

/// <summary>Version 10 binds the existing mutation and outcome to one exact range authority.</summary>
/// <param name="Cluster">Cluster identity.</param>
/// <param name="Route">Owning range at submission.</param>
/// <param name="Configuration">Membership configuration that authorized the mutation.</param>
[System.Runtime.InteropServices.StructLayout(System.Runtime.InteropServices.LayoutKind.Auto)]
internal readonly record struct RangeMutationCodec(Guid Cluster, RangeRoute Route, ulong Configuration)
{
    private const int Limit = ReplicaTransferOptions.MessageBudgetBytes;

    internal static bool HasMarker(ReadOnlySpan<byte> payload) =>
        payload.Length >= 8 && payload.StartsWith("SQR3"u8) && payload[7] == 0;

    internal static ReplicaLogRecord Read(ReadOnlyMemory<byte> bytes, HandoffLogPosition position, out RangeMutationCodec authority)
    {
        if (!HasMarker(bytes.Span) || bytes.Length > Limit)
            throw new InvalidDataException("Missing range mutation frame.");

        try
        {
            var reader = new WireReader(bytes.Span[8..]);
            var cluster = ReadGuid(ref reader);
            var id = ReadGuid(ref reader);
            var owner = ReadGuid(ref reader);
            var configuration = reader.Unsigned();
            var epoch = reader.Unsigned();
            var start = checked((ulong)RangeRetryCheckpoint.ReadBound(ref reader));
            var end = RangeRetryCheckpoint.ReadBound(ref reader);
            authority = new RangeMutationCodec(cluster, new RangeRoute(id, start, end, owner, epoch), configuration);
            return authority.Decode(bytes, position);
        }
        catch (Exception error) when (error is ArgumentException or FormatException or OverflowException)
        {
            throw new InvalidDataException("Malformed range mutation.", error);
        }
    }

    internal static ReplicaLogRecord? ReadData(in FollowerLogEntry entry) =>
        HasMarker(entry.PayloadSpan)
            ? Read(entry.Payload, new HandoffLogPosition(entry.LogIndex, entry.Term), out _)
            : ReplicaLogCodec.DecodeBorrowed(entry.Payload);

    internal byte[] Encode(in ReplicaLogRecord mutation)
    {
        Validate(in mutation);
        var body = ReplicaLogCodec.Encode(in mutation);
        var buffer = new ArrayBufferWriter<byte>();
        var writer = new WireWriter(buffer);
        writer.Raw("SQR3"u8);
        writer.Byte(1);
        writer.Byte(10);
        writer.Byte(RangePartitioner.Version);
        writer.Byte(0);
        WriteGuid(ref writer, Cluster);
        WriteGuid(ref writer, Route.Id);
        WriteGuid(ref writer, Route.Owner);
        writer.Unsigned(Configuration);
        writer.Unsigned(Route.Epoch);
        Span<byte> bound = stackalloc byte[RangeBoundaryCodec.FiniteSize];
        _ = RangeBoundaryCodec.TryWrite(bound, Route.Start, false, out var length);
        writer.Raw(bound[..length]);
        _ = RangeBoundaryCodec.TryWrite(bound, Route.End, Route.End == RangeBoundaryCodec.EndOfSpace, out length);
        writer.Raw(bound[..length]);
        if (body.Length > Limit - writer.Written)
            throw new InvalidDataException("Range mutation exceeds the closed message size.");

        writer.Raw(body);
        var encoded = GC.AllocateUninitializedArray<byte>(buffer.WrittenCount);
        buffer.WrittenSpan.CopyTo(encoded);
        return encoded;
    }

    internal ReplicaLogRecord Decode(ReadOnlyMemory<byte> bytes, HandoffLogPosition position)
    {
        if (bytes.Length > Limit || !bytes.Span.StartsWith("SQR3"u8))
            throw new InvalidDataException("Missing range mutation frame.");

        var reader = new WireReader(bytes.Span[4..]);
        if (reader.Byte() != 1 || reader.Byte() != 10 || reader.Byte() != RangePartitioner.Version || reader.Byte() != 0 ||
            ReadGuid(ref reader) != Cluster || ReadGuid(ref reader) != Route.Id || ReadGuid(ref reader) != Route.Owner ||
            reader.Unsigned() != Configuration || reader.Unsigned() != Route.Epoch || reader.Byte() != 0 ||
            ReadFinite(ref reader) != Route.Start || (Route.End == RangeBoundaryCodec.EndOfSpace
                ? reader.Byte() != 1
                : reader.Byte() != 0 || ReadFinite(ref reader) != Route.End))
            throw new InvalidDataException("Foreign or stale range mutation.");

        var payload = bytes[^reader.Remaining..];
        if (!ReplicaLogCodec.IsWellFormed(payload.Span, position.Index, position.Term))
            throw new InvalidDataException("Invalid range mutation position.");

        var result = ReplicaLogCodec.DecodeBorrowed(payload) ?? InvalidMutation();
        Validate(in result);
        return result with { RangeFramed = true };
    }

    private static ReplicaLogRecord InvalidMutation() => throw new InvalidDataException("Invalid range mutation.");

    private static ulong ReadFinite(ref WireReader reader) =>
        BinaryPrimitives.ReadUInt64BigEndian(reader.ReadBytes(sizeof(ulong), out _).Span);

    private void Validate(in ReplicaLogRecord record)
    {
        if (Cluster == Guid.Empty || Route.Id == Guid.Empty || Route.Owner == Guid.Empty || Route.Owner == Guid.AllBitsSet ||
            Configuration == 0 || Route.Epoch == 0 || Route.Start >= Route.End || Route.End > RangeBoundaryCodec.EndOfSpace ||
            record.LogIndex == 0 || record.Term == 0)
            throw new InvalidDataException("Invalid range mutation authority.");

        try
        {
            var hash = RangePartitioner.HashUtf8(record.KeyPayload.Span);
            if (hash < Route.Start || hash >= Route.End)
                throw new InvalidDataException("Key lies outside the logged range.");
        }
        catch (ArgumentException error)
        {
            throw new InvalidDataException("Malformed mutation key.", error);
        }
    }
}
