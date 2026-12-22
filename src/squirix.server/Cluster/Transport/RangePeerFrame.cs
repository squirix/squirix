using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Transport.Wire;
using static Squirix.Server.Runtime.Contracts.HandoffFields;

namespace Squirix.Server.Cluster.Transport;

internal interface IRangeHandoffHandler
{
    Task<RangePeerFrame?> ExecuteRangeAsync(string peer, RangePeerFrame request, CancellationToken token);
}

internal enum RangePeerAction : byte
{
    Read = 1,
    Append,
    Export,
    Plan,
    ExportTooLarge,
    StageTooLarge,
}

/// <summary>One authenticated request or its term-bound reply. The handoff operation has a distinct range envelope.</summary>
internal sealed class RangePeerFrame : WireMessage
{
    internal static WireParser<RangePeerFrame> Parser { get; } = new(Read);

    internal required RangePeerAction Action { get; init; }
    internal required Guid Group { get; init; }
    internal required RangeTransferIdentity Identity { get; init; }
    internal RangeTransferRecord? Record { get; init; }
    internal bool Precopy { get; init; }
    internal ulong Term { get; init; }
    internal int Part { get; init; }
    internal long Length { get; init; }
    internal Guid Session { get; init; }
    internal ReadOnlyMemory<byte> Bytes { get; init; }
    internal int MaximumKeys { get; init; }
    internal int ByteBudget { get; init; }
    internal int PlannedKeys { get; init; }
    internal HandoffBoundary? Through { get; init; }

    internal static bool HasMarker(ReadOnlySpan<byte> body) => body.StartsWith("SQR3"u8);

    internal bool IsRequest() => Identity.IsValid() && Identity.Start == Identity.Parent.Start && Identity.End == Identity.Parent.End &&
        Through == null && PlannedKeys == 0 && (Action == RangePeerAction.Plan || (MaximumKeys == 0 && ByteBudget == 0)) &&
        (!Precopy || (Action == RangePeerAction.Append && Record?.Step == RangeTransferStep.Freeze)) &&
        (Group == Identity.Parent.Owner || Group == Identity.Target) && Length == 0 && Bytes.IsEmpty && Action switch
        {
            RangePeerAction.Read => Record == null && Term == 0 && Part == 0 && Session == Guid.Empty,
            RangePeerAction.Plan => Record == null && Term == 0 && Part == 0 && Session == Guid.Empty &&
                Identity.Through == null && Group == Identity.Parent.Owner && MaximumKeys is > 0 and <= MaximumPlannedKeys &&
                ByteBudget is >= ImageChunkBytes and <= ReplicaTransferOptions.EntryBatchTargetBytes,
            RangePeerAction.Append => Record != null && Record.Identity == Identity && Record.Group == Group &&
                Record.Position == default && Term > 0 && Part == 0 && Session == Guid.Empty &&
                (Record.Step != RangeTransferStep.Freeze || Record.Freeze == default) &&
                (Record.Step != RangeTransferStep.Seal || Record.Seal == null),
            RangePeerAction.Export => Record is { Step: RangeTransferStep.Freeze } && Record.Identity == Identity &&
                Record.Group == Group && Record.Position.IsValid() && Record.Position == Record.Freeze &&
                Part >= 0 && Session != Guid.Empty && Term >= Record.Position.Term,
            _ => false,
        };

    internal override void Encode(ref WireWriter writer)
    {
        writer.Raw("SQR3"u8);
        writer.Byte(1);
        writer.Byte((byte)Action);
        writer.Boolean(Precopy);
        WriteGuid(ref writer, Group);
        writer.Unsigned(Term);
        writer.Unsigned(checked((ulong)Part));
        writer.Unsigned(checked((ulong)Length));
        WriteGuid(ref writer, Session);
        var id = Identity;
        WriteGuid(ref writer, id.Cluster);
        WriteGuid(ref writer, id.Plan);
        WriteGuid(ref writer, id.Attempt);
        WriteGuid(ref writer, id.Parent.Id);
        WriteGuid(ref writer, id.Parent.Owner);
        WriteGuid(ref writer, id.Target);
        writer.Unsigned(id.Parent.Epoch);
        writer.Unsigned(id.Parent.Start);
        writer.Unsigned(checked((ulong)(id.Parent.End - 1)));
        writer.Unsigned(id.SourceConfiguration);
        writer.Unsigned(id.TargetConfiguration);
        WriteBoundary(ref writer, id.After);
        WriteBoundary(ref writer, id.Through);
        if (Action == RangePeerAction.Plan)
        {
            writer.Unsigned(checked((ulong)MaximumKeys));
            writer.Unsigned(checked((ulong)ByteBudget));
            writer.Unsigned(checked((ulong)PlannedKeys));
            WriteBoundary(ref writer, Through);
        }

        writer.Boolean(Record != null);
        if (Record is { } record)
        {
            WritePosition(ref writer, record.Position);
            writer.Byte((byte)record.Step);
            WritePosition(ref writer, record.Freeze);
            writer.Unsigned(checked((ulong)record.Sequence));
            writer.Text(record.Digest);
            writer.Bytes(record.Chunk);
            WriteOptionalPosition(ref writer, record.Seal);
            WriteOptionalPosition(ref writer, record.Decision);
            WriteOptionalPosition(ref writer, record.Publication);
        }

        writer.Bytes(Bytes);
    }

    private static RangePeerFrame Read(ref WireReader reader)
    {
        if (reader.Remaining > ImageChunkBytes + 32768 || !HasMarker(reader.ReadBytes(4, out _).Span) || reader.Byte() != 1)
            throw new InvalidDataException("Invalid range peer envelope.");

        var action = (RangePeerAction)reader.Byte();
        bool precopy = reader.Boolean();
        var group = ReadGuid(ref reader);
        var term = reader.Unsigned();
        var part = checked((int)reader.Unsigned());
        var length = checked((long)reader.Unsigned());
        var session = ReadGuid(ref reader);
        var cluster = ReadGuid(ref reader);
        var plan = ReadGuid(ref reader);
        var attempt = ReadGuid(ref reader);
        var range = ReadGuid(ref reader);
        var owner = ReadGuid(ref reader);
        var target = ReadGuid(ref reader);
        var epoch = reader.Unsigned();
        var start = reader.Unsigned();
        var end = (UInt128)reader.Unsigned() + 1;
        var id = new RangeTransferIdentity(cluster, plan, attempt, new RangeRoute(range, start, end, owner, epoch),
            start, end, target, reader.Unsigned(), reader.Unsigned(), ReadBoundary(ref reader), ReadBoundary(ref reader));
        var maximumKeys = action == RangePeerAction.Plan ? checked((int)reader.Unsigned()) : 0;
        var byteBudget = action == RangePeerAction.Plan ? checked((int)reader.Unsigned()) : 0;
        var plannedKeys = action == RangePeerAction.Plan ? checked((int)reader.Unsigned()) : 0;
        var through = action == RangePeerAction.Plan ? ReadBoundary(ref reader) : null;
        RangeTransferRecord? record = null;
        if (reader.Boolean())
        {
            var position = ReadPosition(ref reader);
            var step = (RangeTransferStep)reader.Byte();
            var freeze = ReadPosition(ref reader);
            var sequence = checked((int)reader.Unsigned());
            var digest = reader.Text();
            var chunk = reader.Bytes(out _);
            if (chunk.Length > ImageChunkBytes || digest.Length != 64 || !HandoffBoundary.IsHex(digest) ||
                step is < RangeTransferStep.Freeze or > RangeTransferStep.ReleaseFence)
                throw new InvalidDataException("Invalid participant frame.");

            record = new RangeTransferRecord(id, position, step, freeze, sequence, digest, chunk.IsEmpty ? default : chunk,
                ReadOptionalPosition(ref reader), ReadOptionalPosition(ref reader), ReadOptionalPosition(ref reader));
        }

        var bytes = reader.Bytes(out _);
        if (!id.IsValid() || (group != owner && group != target) || action is < RangePeerAction.Read or > RangePeerAction.StageTooLarge ||
            (action == RangePeerAction.Plan && (maximumKeys is <= 0 or > MaximumPlannedKeys ||
                byteBudget is < ImageChunkBytes or > ReplicaTransferOptions.EntryBatchTargetBytes)) ||
            (action == RangePeerAction.StageTooLarge && (part != 0 || !bytes.IsEmpty || length != 0 || precopy ||
                record != null || term == 0 || session != Guid.Empty || group != target)) ||
            (action == RangePeerAction.ExportTooLarge && (part != 0 || !bytes.IsEmpty || length != 0 || precopy ||
                record is not { Step: RangeTransferStep.Freeze } || term == 0 || session == Guid.Empty || group != owner)) ||
            (through != null && !(id with { Through = through }).IsValid()) ||
            bytes.Length > ImageChunkBytes || reader.Remaining != 0)
            throw new InvalidDataException("Malformed range peer frame.");

        return new RangePeerFrame
        {
            Action = action, Group = group, Identity = id, Record = record, Term = term, Part = part,
            Length = length, Session = session, Bytes = bytes, Precopy = precopy,
            MaximumKeys = maximumKeys, ByteBudget = byteBudget, PlannedKeys = plannedKeys, Through = through,
        };
    }
}
