using System;
using System.Buffers;
using System.IO;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Runtime.Contracts;
using Squirix.Transport.Wire;
using static Squirix.Server.Runtime.Contracts.HandoffFields;

namespace Squirix.Server.Storage.Replication;

internal enum RangeGeometryStep : byte
{
    Fence = 1,
    Apply,
    Release,
    Abort,
}

/// <summary>A geometry-only change. The owner and catalog have independent Raft positions.</summary>
internal sealed record RangeGeometryRecord(
    Guid Cluster, RangeChange Change, ulong Reservation, RangeGeometryStep Step, HandoffLogPosition Position,
    HandoffLogPosition Barrier = default, HandoffLogPosition Decision = default, HandoffLogPosition Publication = default)
{
    private const byte Geometry = 0x80;
    private const byte Split = 1;

    internal Guid Group => Change.Parents[0].Owner;

    internal static bool HasMarker(ReadOnlySpan<byte> payload) =>
        payload.Length >= 8 && payload.StartsWith("SQR3"u8) && payload[7] == Geometry;

    internal string FenceDigest()
    {
        var fence = new RangeGeometryRecord(Cluster, Change, Reservation, RangeGeometryStep.Fence, Barrier, Barrier);
        return ReplicaTargetStageDigest.Hash(fence.Encode());
    }

    internal byte[] Encode()
    {
        Validate();
        var buffer = new ArrayBufferWriter<byte>();
        var writer = new WireWriter(buffer);
        writer.Raw("SQR3"u8);
        writer.Byte(1);
        writer.Byte(10);
        writer.Byte(RangePartitioner.Version);
        writer.Byte(Geometry);
        writer.Byte((byte)Step);
        writer.Byte(Split);
        WritePosition(ref writer, Position);
        WriteGuid(ref writer, Cluster);
        WriteGuid(ref writer, Change.Plan);
        WriteGuid(ref writer, Change.Attempt);
        writer.Unsigned(Reservation);
        WriteGuid(ref writer, Group);
        writer.Unsigned(Change.SourceConfiguration);

        // A single cut and one owner make gaps, overlaps and cross-group moves unrepresentable.
        var parent = Change.Parents[0];
        var left = Change.Successors[0];
        var right = Change.Successors[1];
        RangeRetryCheckpoint.WriteBound(ref writer, parent.Start);
        RangeRetryCheckpoint.WriteBound(ref writer, left.End);
        RangeRetryCheckpoint.WriteBound(ref writer, parent.End);
        WriteGuid(ref writer, parent.Id);
        writer.Unsigned(parent.Epoch);
        WriteGuid(ref writer, left.Id);
        writer.Unsigned(left.Epoch);
        WriteGuid(ref writer, right.Id);
        writer.Unsigned(right.Epoch);
        WritePosition(ref writer, Barrier);
        WritePosition(ref writer, Decision);
        WritePosition(ref writer, Publication);
        return buffer.WrittenSpan.ToArray();
    }

    internal static RangeGeometryRecord Decode(ReadOnlySpan<byte> bytes)
    {
        if (!HasMarker(bytes) || bytes[4] != 1 || bytes[5] != 10 || bytes[6] != RangePartitioner.Version)
            throw new InvalidDataException("Incompatible range geometry header.");

        var reader = new WireReader(bytes[8..]);
        var step = (RangeGeometryStep)reader.Byte();
        if (reader.Byte() != Split)
            throw new InvalidDataException("Unknown geometry operation.");

        var position = ReadPosition(ref reader);
        var cluster = ReadGuid(ref reader);
        var plan = ReadGuid(ref reader);
        var attempt = ReadGuid(ref reader);
        ulong reservation = reader.Unsigned();
        var group = ReadGuid(ref reader);
        ulong configuration = reader.Unsigned();
        var start = RangeRetryCheckpoint.ReadBound(ref reader);
        var cut = RangeRetryCheckpoint.ReadBound(ref reader);
        var end = RangeRetryCheckpoint.ReadBound(ref reader);
        if (start >= cut || cut >= end)
            throw new InvalidDataException("The split point is not inside the parent.");

        var parent = new RangeRoute(ReadGuid(ref reader), (ulong)start, end, group, reader.Unsigned());
        var left = new RangeRoute(ReadGuid(ref reader), (ulong)start, cut, group, reader.Unsigned());
        var right = new RangeRoute(ReadGuid(ref reader), (ulong)cut, end, group, reader.Unsigned());
        var change = new RangeChange(plan, attempt, configuration, configuration, [parent], [left, right]);
        var record = new RangeGeometryRecord(cluster, change, reservation, step, position,
            ReadPosition(ref reader), ReadPosition(ref reader), ReadPosition(ref reader));
        if (reader.Remaining != 0)
            throw new InvalidDataException("Unexpected trailing geometry bytes.");

        record.Validate();
        return record;
    }

    private void Validate()
    {
        if (Cluster == Guid.Empty || Reservation == 0 || Change == null || Change.Plan == Guid.Empty || Change.Attempt == Guid.Empty ||
            Change.After != null || Change.Through != null || Change.Parents is not { IsDefault: false, Length: 1 } ||
            Change.Successors is not { IsDefault: false, Length: 2 } || Change.SourceConfiguration == 0 ||
            Change.TargetConfiguration != Change.SourceConfiguration || Group == Guid.Empty || Group == Guid.AllBitsSet)
            throw new InvalidDataException("Invalid range geometry identity.");

        var parent = Change.Parents[0];
        var left = Change.Successors[0];
        var right = Change.Successors[1];
        if (parent.Id == Guid.Empty || left.Id == Guid.Empty || right.Id == Guid.Empty ||
            parent.Id == left.Id || parent.Id == right.Id || left.Id == right.Id ||
            left.Owner != Group || right.Owner != Group || parent.Epoch == 0 || left.Epoch <= parent.Epoch || right.Epoch <= parent.Epoch ||
            parent.Start != left.Start || left.Start >= left.End || left.End != right.Start || right.Start >= right.End ||
            right.End != parent.End || parent.End > RangeBoundaryCodec.EndOfSpace)
            throw new InvalidDataException("Invalid split geometry.");

        if (!Position.IsValid() || Position.Index <= Change.SourceConfiguration)
            throw new InvalidDataException("Invalid owner position.");

        bool fenced = Barrier.IsValid() && Barrier.Index > Change.SourceConfiguration && Position.Follows(Barrier);
        bool decided = Decision.IsValid() && Decision.Index > Reservation;
        bool valid = Step switch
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
