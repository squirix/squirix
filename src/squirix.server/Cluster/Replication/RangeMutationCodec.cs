using System;
using System.Buffers;
using System.Buffers.Binary;
using System.IO;
using Squirix.Networking.Scurry;
using Squirix.Server.Runtime.Contracts;
using Squirix.Transport.Wire;
using static Squirix.Server.Runtime.Contracts.HandoffFields;

namespace Squirix.Server.Cluster.Replication;

/// <summary>Version 10 binds the existing mutation and outcome to one exact range authority.</summary>
internal readonly record struct RangeMutationCodec(Guid Cluster, RangeRoute Route, ulong Configuration)
{
    private const int Limit = 16 * 1024 * 1024;

    internal byte[] Encode(in ReplicaLogRecord mutation)
    {
        Validate(mutation);
        var body = ReplicaLogCodec.Encode(mutation);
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
        return buffer.WrittenSpan.ToArray();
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

        var result = ReplicaLogCodec.DecodeBorrowed(payload) ?? throw new InvalidDataException("Invalid range mutation.");
        Validate(result);
        return result;
    }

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
            ulong hash = RangePartitioner.HashUtf8(record.KeyPayload.Span);
            if (hash < Route.Start || hash >= Route.End)
                throw new InvalidDataException("Key lies outside the logged range.");
        }
        catch (ArgumentException error)
        {
            throw new InvalidDataException("Malformed mutation key.", error);
        }
    }
}
