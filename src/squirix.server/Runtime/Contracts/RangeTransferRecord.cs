using System;
using System.Buffers;
using System.Buffers.Binary;
using System.IO;
using Squirix.Networking.Scurry;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Primitives;
using static Squirix.Server.Runtime.Contracts.HandoffFields;

namespace Squirix.Server.Runtime.Contracts;

/// <summary>One committed participant record. The outer WAL supplies durability and the expected log position.</summary>
/// <param name="Identity">Frozen interval and participant identities.</param>
/// <param name="Position">Position in the participant log.</param>
/// <param name="Step">Transfer transition.</param>
/// <param name="Freeze">Source freeze position.</param>
/// <param name="Sequence">Image chunk sequence number.</param>
/// <param name="Digest">Digest required by the transition.</param>
/// <param name="Chunk">Encoded data for a chunk record.</param>
/// <param name="Seal">Target seal position.</param>
/// <param name="Decision">Catalog decision position.</param>
/// <param name="Publication">Catalog publication position.</param>
internal sealed record RangeTransferRecord(
    RangeTransferIdentity Identity,
    HandoffLogPosition Position,
    RangeTransferStep Step,
    HandoffLogPosition Freeze,
    int Sequence,
    string Digest,
    ReadOnlyMemory<byte> Chunk = default,
    HandoffLogPosition? Seal = null,
    HandoffLogPosition? Decision = null,
    HandoffLogPosition? Publication = null)
{
    internal Guid Group => Step is RangeTransferStep.Freeze or RangeTransferStep.Retire or RangeTransferStep.ReleaseFence ? Identity.Parent.Owner : Identity.Target;

    private static ReadOnlySpan<byte> Marker => "SQR3"u8;

    internal static RangeTransferRecord Decode(ReadOnlySpan<byte> bytes)
    {
        if (bytes.Length > ImageChunkBytes + 32768 || !bytes.StartsWith(Marker))
            throw new InvalidDataException("Incompatible range journal frame.");

        try
        {
            var reader = new WireReader(bytes[Marker.Length..]);
            if (reader.Byte() != 1 || reader.Byte() != 10 || reader.Byte() != RangePartitioner.Version)
                throw new InvalidDataException("Unknown range journal version.");

            var step = RangeRecordTags.ReadTransfer(reader.Byte());
            var position = ReadPosition(ref reader);
            var cluster = ReadGuid(ref reader);
            var plan = ReadGuid(ref reader);
            var attempt = ReadGuid(ref reader);
            var range = ReadGuid(ref reader);
            var owner = ReadGuid(ref reader);
            var target = ReadGuid(ref reader);
            var epoch = reader.Unsigned();
            var parent = new RangeRoute(range, checked((ulong)ReadBound(ref reader)), ReadBound(ref reader), owner, epoch);
            var identity = new RangeTransferIdentity(
                cluster,
                plan,
                attempt,
                parent,
                checked((ulong)ReadBound(ref reader)),
                ReadBound(ref reader),
                target,
                reader.Unsigned(),
                reader.Unsigned(),
                ReadBoundary(ref reader),
                ReadBoundary(ref reader));
            var record = new RangeTransferRecord(
                identity,
                position,
                step,
                ReadPosition(ref reader),
                int.CreateChecked(reader.Unsigned()),
                reader.Text(),
                reader.Bytes(out _),
                ReadOptionalPosition(ref reader),
                ReadOptionalPosition(ref reader),
                ReadOptionalPosition(ref reader));
            var invalid = reader.Remaining != 0 || !record.Valid();
            if (invalid)
                throw new InvalidDataException("Invalid range journal contents.");

            var empty = record.Chunk.IsEmpty;
            return empty ? record with { Chunk = default } : record;
        }
        catch (Exception error) when (error is ArgumentException or FormatException or OverflowException)
        {
            throw new InvalidDataException("Invalid range journal encoding.", error);
        }
    }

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
        writer.Byte(RangeRecordTags.Encode(Step));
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
        writer.Unsigned(ulong.CreateChecked(Sequence));
        writer.Text(Digest);
        writer.Bytes(Chunk);
        WriteOptionalPosition(ref writer, Seal);
        WriteOptionalPosition(ref writer, Decision);
        WriteOptionalPosition(ref writer, Publication);
        return [.. buffer.WrittenSpan];
    }

    private static UInt128 ReadBound(ref WireReader reader)
    {
        var tag = reader.Byte();
        return tag switch
        {
            0 => BinaryPrimitives.ReadUInt64BigEndian(reader.ReadBytes(8, out _).Span),
            1 => RangeBoundaryCodec.EndOfSpace,
            _ => throw new InvalidDataException("Unknown bound tag."),
        };
    }

    private static void WriteBound(ref WireWriter writer, UInt128 value)
    {
        Span<byte> field = stackalloc byte[RangeBoundaryCodec.FiniteSize];
        if (!RangeBoundaryCodec.TryWrite(field, value, value == RangeBoundaryCodec.EndOfSpace, out var length))
            throw new InvalidDataException("Invalid bound.");

        writer.Raw(field[..length]);
    }

    private bool Valid()
    {
        var cancelledBeforeFreeze = Freeze == default && Step is RangeTransferStep.Abort or RangeTransferStep.ReleaseFence && Sequence == 0 &&
                                    Digest.AsSpan().SequenceEqual(ReplicaTargetStageDigest.Empty) && Seal == null;
        var invalid = !Identity.IsValid() || !Position.IsValid() || (!Freeze.IsValid() && !cancelledBeforeFreeze) || Sequence < 0 || Digest.Length != 64 ||
                      !HandoffBoundary.IsHex(Digest) || Chunk.Length > ImageChunkBytes || Step == RangeTransferStep.Chunk == Chunk.IsEmpty || (Seal is { } s && !s.IsValid()) ||
                      (Decision is { } d && !d.IsValid()) || (Publication is { } p && (Decision == null || !p.Follows(Decision.Value)));
        return !invalid && ValidStep();
    }

    private bool ValidStep()
    {
        return Step switch
        {
            RangeTransferStep.Freeze => Position == Freeze && Seal == null && Decision == null && Publication == null,
            RangeTransferStep.Chunk => Seal == null && Decision == null && Publication == null &&
                                       string.Equals(ReplicaTargetStageDigest.Hash(Chunk.Span), Digest, StringComparison.Ordinal),
            RangeTransferStep.Seal => Seal == Position && Decision == null && Publication == null,
            RangeTransferStep.Activate => Seal != null && Position.Follows(Seal.Value) && Decision != null && Publication == null,
            RangeTransferStep.Publish => Seal != null && Decision != null && Publication != null,
            RangeTransferStep.Retire => Position.Follows(Freeze) && Seal != null && Decision != null && Publication != null,
            RangeTransferStep.Abort => Decision != null && Publication == null,
            RangeTransferStep.ReleaseFence => Position.Follows(Freeze) && Decision != null && Publication == null && Seal == null,
            _ => false,
        };
    }
}
