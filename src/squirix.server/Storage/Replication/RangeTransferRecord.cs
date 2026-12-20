using System;
using System.Buffers;
using System.IO;
using Squirix.Networking.Scurry;
using Squirix.Server.Runtime.Contracts;
using Squirix.Transport.Wire;
using static Squirix.Server.Runtime.Contracts.HandoffFields;

namespace Squirix.Server.Storage.Replication;

internal enum RangeTransferStep : byte
{
    Freeze = 1,
    Chunk,
    Seal,
    Activate,
    Publish,
    Retire,
    Abort,
    ReleaseFence,
}

internal sealed record RangeTransferIdentity(
    Guid Cluster, Guid Plan, Guid Attempt, RangeRoute Parent, ulong Start, UInt128 End,
    Guid Target, ulong SourceConfiguration, ulong TargetConfiguration, HandoffBoundary? After, HandoffBoundary? Through)
{
    internal bool IsValid()
    {
        if (Cluster == Guid.Empty || Plan == Guid.Empty || Attempt == Guid.Empty || Parent.Id == Guid.Empty ||
            Parent.Owner == Guid.Empty || Target == Guid.Empty || Parent.Owner == Target || Parent.Epoch == 0 ||
            SourceConfiguration == 0 || TargetConfiguration == 0 || Start < Parent.Start || End > Parent.End ||
            End <= Start || Parent.End > RangeBoundaryCodec.EndOfSpace)
            return false;

        return TryHash(After, out var from) && TryHash(Through, out var to) &&
               (After == null || Through == null || from < to || (from == to && HandoffBoundary.Compare(After, Through) < 0));
    }

    internal bool Overlaps(RangeTransferIdentity other) =>
        Start < other.End && other.Start < End && !EndsBefore(this, other) && !EndsBefore(other, this);

    private static bool EndsBefore(RangeTransferIdentity first, RangeTransferIdentity second)
    {
        if (first.Through == null || second.After == null ||
            !first.TryHash(first.Through, out var end) || !second.TryHash(second.After, out var start))
            return false;

        return end < start || (end == start && HandoffBoundary.Compare(first.Through, second.After) <= 0);
    }

    private bool TryHash(HandoffBoundary? cursor, out ulong hash)
    {
        hash = 0;
        if (cursor == null)
            return true;
        if (!cursor.IsValid() || cursor.Namespace.Length is 0 or > 6144 || cursor.Key.Length is 0 or > 6144)
            return false;

        _ = WireReader.Utf8.GetCharCount(Convert.FromHexString(cursor.Namespace));
        hash = RangePartitioner.HashUtf8(Convert.FromHexString(cursor.Key));
        return hash >= Start && hash < End;
    }
}

/// <summary>One committed participant record. The outer WAL supplies durability and the expected log position.</summary>
internal sealed record RangeTransferRecord(
    RangeTransferIdentity Identity, HandoffLogPosition Position, RangeTransferStep Step,
    HandoffLogPosition Freeze, int Sequence, string Digest, ReadOnlyMemory<byte> Chunk = default,
    HandoffLogPosition? Seal = null, HandoffLogPosition? Decision = null, HandoffLogPosition? Publication = null)
{
    private static ReadOnlySpan<byte> Marker => "SQR3"u8;

    internal Guid Group => Step is RangeTransferStep.Freeze or RangeTransferStep.Retire or RangeTransferStep.ReleaseFence ? Identity.Parent.Owner : Identity.Target;

    internal byte[] Encode()
    {
        if (!Valid())
            throw new InvalidDataException("Malformed range transfer record.");

        var buffer = new ArrayBufferWriter<byte>();
        var writer = new WireWriter(buffer);
        writer.Raw(Marker);
        writer.Byte(1);
        writer.Byte(10);
        writer.Byte(RangePartitioner.Version);
        writer.Byte((byte)Step);
        WritePosition(ref writer, Position);
        WriteGuid(ref writer, Identity.Cluster);
        WriteGuid(ref writer, Identity.Plan);
        WriteGuid(ref writer, Identity.Attempt);
        WriteGuid(ref writer, Identity.Parent.Id);
        WriteGuid(ref writer, Identity.Parent.Owner);
        WriteGuid(ref writer, Identity.Target);
        writer.Unsigned(Identity.Parent.Epoch);
        WriteBound(ref writer, Identity.Parent.Start);
        WriteBound(ref writer, Identity.Parent.End);
        WriteBound(ref writer, Identity.Start);
        WriteBound(ref writer, Identity.End);
        writer.Unsigned(Identity.SourceConfiguration);
        writer.Unsigned(Identity.TargetConfiguration);
        WriteBoundary(ref writer, Identity.After);
        WriteBoundary(ref writer, Identity.Through);
        WritePosition(ref writer, Freeze);
        writer.Unsigned((ulong)Sequence);
        writer.Text(Digest);
        writer.Bytes(Chunk);
        WriteOptionalPosition(ref writer, Seal);
        WriteOptionalPosition(ref writer, Decision);
        WriteOptionalPosition(ref writer, Publication);
        return buffer.WrittenSpan.ToArray();
    }

    internal static RangeTransferRecord Decode(ReadOnlySpan<byte> bytes)
    {
        if (bytes.Length > ImageChunkBytes + 32768 || !bytes.StartsWith(Marker))
            throw new InvalidDataException("Incompatible range journal frame.");

        try
        {
            var reader = new WireReader(bytes[Marker.Length..]);
            if (reader.Byte() != 1 || reader.Byte() != 10 || reader.Byte() != RangePartitioner.Version)
                throw new InvalidDataException("Unknown range journal version.");

            var step = (RangeTransferStep)reader.Byte();
            var position = ReadPosition(ref reader);
            var cluster = ReadGuid(ref reader);
            var plan = ReadGuid(ref reader);
            var attempt = ReadGuid(ref reader);
            var range = ReadGuid(ref reader);
            var owner = ReadGuid(ref reader);
            var target = ReadGuid(ref reader);
            ulong epoch = reader.Unsigned();
            var parent = new RangeRoute(range, checked((ulong)ReadBound(ref reader)), ReadBound(ref reader), owner, epoch);
            var identity = new RangeTransferIdentity(cluster, plan, attempt, parent, checked((ulong)ReadBound(ref reader)),
                ReadBound(ref reader), target, reader.Unsigned(), reader.Unsigned(), ReadBoundary(ref reader), ReadBoundary(ref reader));
            var record = new RangeTransferRecord(identity, position, step, ReadPosition(ref reader), checked((int)reader.Unsigned()),
                reader.Text(), reader.Bytes(out _), ReadOptionalPosition(ref reader), ReadOptionalPosition(ref reader), ReadOptionalPosition(ref reader));
            if (reader.Remaining != 0 || !record.Valid())
                throw new InvalidDataException("Invalid range journal contents.");

            return record.Chunk.IsEmpty ? record with { Chunk = default } : record;
        }
        catch (Exception error) when (error is ArgumentException or FormatException or OverflowException)
        {
            throw new InvalidDataException("Invalid range journal encoding.", error);
        }
    }

    private bool Valid()
    {
        bool cancelledBeforeFreeze = Freeze == default && Step is RangeTransferStep.Abort or RangeTransferStep.ReleaseFence &&
            Sequence == 0 && Digest == ReplicaTargetStageDigest.Empty && Seal == null;
        if (!Identity.IsValid() || !Position.IsValid() || (!Freeze.IsValid() && !cancelledBeforeFreeze) || Sequence < 0 ||
            Digest.Length != 64 || !HandoffBoundary.IsHex(Digest) || Chunk.Length > ImageChunkBytes ||
            (Step == RangeTransferStep.Chunk) == Chunk.IsEmpty || Seal is { } s && !s.IsValid() ||
            Decision is { } d && !d.IsValid() || Publication is { } p && (Decision == null || !p.Follows(Decision.Value)))
            return false;

        return Step switch
        {
            RangeTransferStep.Freeze => Position == Freeze && Seal == null && Decision == null && Publication == null,
            RangeTransferStep.Chunk => Seal == null && Decision == null && Publication == null && ReplicaTargetStageDigest.Hash(Chunk.Span) == Digest,
            RangeTransferStep.Seal => Seal == Position && Decision == null && Publication == null,
            RangeTransferStep.Activate => Seal != null && Position.Follows(Seal.Value) && Decision != null && Publication == null,
            RangeTransferStep.Publish => Seal != null && Decision != null && Publication != null,
            RangeTransferStep.Retire => Position.Follows(Freeze) && Seal != null && Decision != null && Publication != null,
            RangeTransferStep.Abort => Decision != null && Publication == null,
            RangeTransferStep.ReleaseFence => Position.Follows(Freeze) && Decision != null && Publication == null && Seal == null,
            _ => false,
        };
    }

    private static void WriteBound(ref WireWriter writer, UInt128 value)
    {
        Span<byte> field = stackalloc byte[RangeBoundaryCodec.FiniteSize];
        if (!RangeBoundaryCodec.TryWrite(field, value, value == RangeBoundaryCodec.EndOfSpace, out var length))
            throw new InvalidDataException("Invalid bound.");

        writer.Raw(field[..length]);
    }

    private static UInt128 ReadBound(ref WireReader reader)
    {
        byte tag = reader.Byte();
        return tag switch
        {
            0 => System.Buffers.Binary.BinaryPrimitives.ReadUInt64BigEndian(reader.ReadBytes(8, out _).Span),
            1 => RangeBoundaryCodec.EndOfSpace,
            _ => throw new InvalidDataException("Unknown bound tag."),
        };
    }
}
