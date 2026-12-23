using System;
using System.Buffers;
using System.IO;
using Squirix.Networking.Scurry;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Primitives;
using static Squirix.Server.Runtime.Contracts.HandoffFields;

namespace Squirix.Server.Runtime.Contracts;

/// <summary>A geometry-only change. The owner and catalog have independent Raft positions.</summary>
/// <param name="Cluster">Cluster identity.</param>
/// <param name="Change">Parent and successor descriptors.</param>
/// <param name="Reservation">Catalog reservation revision.</param>
/// <param name="Step">Geometry transition recorded in the participant log.</param>
/// <param name="Position">Position in the participant log.</param>
/// <param name="Barrier">Source fence position.</param>
/// <param name="Decision">Catalog decision position.</param>
/// <param name="Publication">Catalog publication position.</param>
internal sealed record RangeGeometryRecord(
    Guid Cluster,
    RangeChange Change,
    ulong Reservation,
    RangeGeometryStep Step,
    HandoffLogPosition Position,
    HandoffLogPosition Barrier = default,
    HandoffLogPosition Decision = default,
    HandoffLogPosition Publication = default)
{
    private const byte Geometry = 0x80;
    private const byte Split = 1;
    private const byte Merge = 2;

    internal Guid Group => Change.Parents[0].Owner;

    internal static bool HasMarker(ReadOnlySpan<byte> payload) =>
        payload.Length >= 8 && payload.StartsWith("SQR3"u8) && payload[7] == Geometry;

    internal static RangeGeometryRecord Decode(ReadOnlySpan<byte> bytes)
    {
        if (!HasMarker(bytes) || bytes[4] != 1 || bytes[5] != 10 || bytes[6] != RangePartitioner.Version)
            throw new InvalidDataException("Incompatible range geometry header.");

        var reader = new WireReader(bytes[8..]);
        var step = RangeRecordTags.ReadGeometry(reader.Byte());
        var shape = reader.Byte();
        if (shape is not (Split or Merge))
            throw new InvalidDataException("Unknown geometry operation.");

        var position = ReadPosition(ref reader);
        var cluster = ReadGuid(ref reader);
        var plan = ReadGuid(ref reader);
        var attempt = ReadGuid(ref reader);
        var reservation = reader.Unsigned();
        var group = ReadGuid(ref reader);
        var configuration = reader.Unsigned();
        var start = RangeBounds.ReadBound(ref reader);
        var cut = RangeBounds.ReadBound(ref reader);
        var end = RangeBounds.ReadBound(ref reader);
        if (start >= cut || cut >= end)
            throw new InvalidDataException("The shared boundary is not interior to the range.");

        var whole = new RangeRoute(ReadGuid(ref reader), (ulong)start, end, group, reader.Unsigned());
        var left = new RangeRoute(ReadGuid(ref reader), (ulong)start, cut, group, reader.Unsigned());
        var right = new RangeRoute(ReadGuid(ref reader), (ulong)cut, end, group, reader.Unsigned());
        var change = shape == Split
            ? new RangeChange(plan, attempt, configuration, configuration, [whole], [left, right])
            : new RangeChange(plan, attempt, configuration, configuration, [left, right], [whole]);
        var record = new RangeGeometryRecord(
            cluster,
            change,
            reservation,
            step,
            position,
            ReadPosition(ref reader),
            ReadPosition(ref reader),
            ReadPosition(ref reader));
        if (reader.Remaining != 0)
            throw new InvalidDataException("Unexpected trailing geometry bytes.");

        _ = record.Validate();
        return record;
    }

    internal string FenceDigest()
    {
        var fence = new RangeGeometryRecord(Cluster, Change, Reservation, RangeGeometryStep.Fence, Barrier, Barrier);
        return ReplicaTargetStageDigest.Hash(fence.Encode());
    }

    internal byte[] Encode()
    {
        var (shape, whole, left, right) = Validate();
        var buffer = new ArrayBufferWriter<byte>();
        var writer = new WireWriter(buffer);
        writer.Raw("SQR3"u8);
        writer.Byte(1);
        writer.Byte(10);
        writer.Byte(RangePartitioner.Version);
        writer.Byte(Geometry);
        writer.Byte(RangeRecordTags.Encode(Step));
        writer.Byte(shape);
        WritePosition(ref writer, Position);
        WriteGuid(ref writer, Cluster);
        WriteGuid(ref writer, Change.Plan);
        WriteGuid(ref writer, Change.Attempt);
        writer.Unsigned(Reservation);
        WriteGuid(ref writer, Group);
        writer.Unsigned(Change.SourceConfiguration);

        // A single cut and one owner make gaps, overlaps and cross-group moves unrepresentable.
        RangeBounds.WriteBound(ref writer, whole.Start);
        RangeBounds.WriteBound(ref writer, left.End);
        RangeBounds.WriteBound(ref writer, whole.End);
        WriteGuid(ref writer, whole.Id);
        writer.Unsigned(whole.Epoch);
        WriteGuid(ref writer, left.Id);
        writer.Unsigned(left.Epoch);
        WriteGuid(ref writer, right.Id);
        writer.Unsigned(right.Epoch);
        WritePosition(ref writer, Barrier);
        WritePosition(ref writer, Decision);
        WritePosition(ref writer, Publication);
        return [.. buffer.WrittenSpan];
    }

    private (byte Shape, RangeRoute Whole, RangeRoute Left, RangeRoute Right) Validate()
    {
        if (Cluster == Guid.Empty || Reservation == 0 || Change == null || Change.Plan == Guid.Empty || Change.Attempt == Guid.Empty ||
            Change.After != null || Change.Through != null || Change.Parents.IsDefaultOrEmpty || Change.Successors.IsDefaultOrEmpty ||
            Change.SourceConfiguration == 0 ||
            Change.TargetConfiguration != Change.SourceConfiguration || Group == Guid.Empty || Group == Guid.AllBitsSet)
            throw new InvalidDataException("Invalid range geometry identity.");

        var (shape, whole, left, right) = (Change.Parents.Length, Change.Successors.Length) switch
        {
            (1, 2) => (Split, Change.Parents[0], Change.Successors[0], Change.Successors[1]),
            (2, 1) => (Merge, Change.Successors[0], Change.Parents[0], Change.Parents[1]),
            _ => throw new InvalidDataException("Invalid geometry arity."),
        };
        var fresh = shape == Split
            ? whole.Epoch > 0 && left.Epoch > whole.Epoch && right.Epoch > whole.Epoch
            : left.Epoch > 0 && right.Epoch > 0 && whole.Epoch > Math.Max(left.Epoch, right.Epoch);
        if (!fresh || whole.Id == Guid.Empty || left.Id == Guid.Empty || right.Id == Guid.Empty ||
            whole.Id == left.Id || whole.Id == right.Id || left.Id == right.Id ||
            whole.Owner != Group || left.Owner != Group || right.Owner != Group ||
            whole.Start != left.Start || left.Start >= left.End || left.End != right.Start || right.Start >= right.End ||
            right.End != whole.End || whole.End > RangeBoundaryCodec.EndOfSpace)
            throw new InvalidDataException("Invalid split or merge geometry.");

        ValidatePositions();
        return (shape, whole, left, right);
    }

    private void ValidatePositions()
    {
        if (!Position.IsValid() || Position.Index <= Change.SourceConfiguration)
            throw new InvalidDataException("Invalid owner position.");

        var fenced = Barrier.IsValid() && Barrier.Index > Change.SourceConfiguration && Position.Follows(Barrier);
        var decided = Decision.IsValid() && Decision.Index > Reservation;
        var valid = Step switch
        {
            RangeGeometryStep.Fence => Barrier == Position && Decision == default && Publication == default,
            RangeGeometryStep.Apply => fenced && decided && Publication == default,
            RangeGeometryStep.Release => fenced && decided && Publication.Follows(Decision),
            RangeGeometryStep.Abort => (Barrier == default || fenced) && decided && Publication == default,
            _ => false,
        };
        if (!valid)
            throw new InvalidDataException("Invalid geometry proof positions.");
    }
}
