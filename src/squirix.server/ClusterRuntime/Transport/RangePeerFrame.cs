using System;
using System.IO;
using Squirix.Networking.Scurry;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Runtime.Contracts;
using Squirix.Transport.Wire;
using static Squirix.Server.Runtime.Contracts.HandoffFields;

namespace Squirix.Server.ClusterRuntime.Transport;

/// <summary>One authenticated request or its term-bound reply. The handoff operation has a distinct range envelope.</summary>
internal sealed class RangePeerFrame : WireMessage
{
    private const byte SuffixVersion = 2;
    private const byte WholeVersion = 1;

    internal static WireParser<RangePeerFrame> Parser { get; } = new(Read);

    internal required RangePeerAction Action { get; init; }

    internal int ByteBudget { get; init; }

    internal ReadOnlyMemory<byte> Bytes { get; init; }

    internal required Guid Group { get; init; }

    internal required RangeTransferIdentity Identity { get; init; }

    internal long Length { get; init; }

    internal int MaximumKeys { get; init; }

    internal int Part { get; init; }

    internal int PlannedKeys { get; init; }

    internal bool Precopy { get; init; }

    internal RangeTransferRecord? Record { get; init; }

    internal Guid Session { get; init; }

    internal ulong Term { get; init; }

    internal HandoffBoundary? Through { get; init; }

    internal static bool HasMarker(ReadOnlySpan<byte> body) => body.StartsWith("SQR3"u8);

    internal override void Encode(ref WireWriter writer)
    {
        writer.Raw("SQR3"u8);

        // Keep whole-range messages byte-for-byte compatible. A suffix needs its own lower bound.
        var suffix = Identity.Start != Identity.Parent.Start;
        writer.Byte(suffix ? SuffixVersion : WholeVersion);
        writer.Byte(EncodeAction(Action));
        writer.Boolean(Precopy);
        WriteGuid(ref writer, Group);
        writer.Unsigned(Term);
        writer.Unsigned(ulong.CreateChecked(Part));
        writer.Unsigned(ulong.CreateChecked(Length));
        WriteGuid(ref writer, Session);
        WriteIdentity(ref writer, Identity, suffix);
        if (Action == RangePeerAction.Plan)
        {
            writer.Unsigned(ulong.CreateChecked(MaximumKeys));
            writer.Unsigned(ulong.CreateChecked(ByteBudget));
            writer.Unsigned(ulong.CreateChecked(PlannedKeys));
            WriteBoundary(ref writer, Through);
        }

        writer.Boolean(Record != null);
        if (Record is { } record)
        {
            WritePosition(ref writer, record.Position);
            writer.Byte(RangeRecordTags.Encode(record.Step));
            WritePosition(ref writer, record.Freeze);
            writer.Unsigned(ulong.CreateChecked(record.Sequence));
            writer.Text(record.Digest);
            writer.Bytes(record.Chunk);
            WriteOptionalPosition(ref writer, record.Seal);
            WriteOptionalPosition(ref writer, record.Decision);
            WriteOptionalPosition(ref writer, record.Publication);
        }

        writer.Bytes(Bytes);
    }

    internal bool IsRequest() => ValidInterval(Identity) && Through == null && PlannedKeys == 0 &&
                                 (Action == RangePeerAction.Plan || (MaximumKeys == 0 && ByteBudget == 0)) &&
                                 (!Precopy || (Action == RangePeerAction.Append && Record?.Step == RangeTransferStep.Freeze)) &&
                                 (Group == Identity.Parent.Owner || Group == Identity.Target) && Length == 0 && Bytes.IsEmpty && Action switch
                                 {
                                     RangePeerAction.Read => Record == null && Term == 0 && Part == 0 && Session == Guid.Empty,
                                     RangePeerAction.Plan => Record == null && Term == 0 && Part == 0 && Session == Guid.Empty && Identity.Through == null &&
                                                             Group == Identity.Parent.Owner && MaximumKeys is > 0 and <= MaximumPlannedKeys &&
                                                             ByteBudget is >= ImageChunkBytes and <= ReplicaTransferOptions.EntryBatchTargetBytes,
                                     RangePeerAction.Append => Record != null && Record.Identity == Identity && Record.Group == Group && Record.Position == default && Term > 0 &&
                                                               Part == 0 && Session == Guid.Empty && (Record.Step != RangeTransferStep.Freeze || Record.Freeze == default) &&
                                                               (Record.Step != RangeTransferStep.Seal || Record.Seal == null),
                                     RangePeerAction.Export => Record is { Step: RangeTransferStep.Freeze } && Record.Identity == Identity && Record.Group == Group &&
                                                               Record.Position.IsValid() && Record.Position == Record.Freeze && Part >= 0 && Session != Guid.Empty &&
                                                               Term >= Record.Position.Term,
                                     _ => false,
                                 };

    private static byte EncodeAction(RangePeerAction value) => value switch
    {
        RangePeerAction.Read => 1,
        RangePeerAction.Append => 2,
        RangePeerAction.Export => 3,
        RangePeerAction.Plan => 4,
        RangePeerAction.ExportTooLarge => 5,
        RangePeerAction.StageTooLarge => 6,
        _ => throw new InvalidDataException("Unknown range action tag."),
    };

    private static RangePeerFrame Read(ref WireReader reader)
    {
        if (reader.Remaining > ImageChunkBytes + 32768 || !HasMarker(reader.ReadBytes(4, out _).Span))
            throw new InvalidDataException("Invalid range peer envelope.");

        var version = reader.Byte();
        if (version is not (WholeVersion or SuffixVersion))
            throw new InvalidDataException("Invalid range peer version.");

        var action = ReadAction(reader.Byte());
        var precopy = reader.Boolean();
        var group = ReadGuid(ref reader);
        var term = reader.Unsigned();
        var part = int.CreateChecked(reader.Unsigned());
        var length = long.CreateChecked(reader.Unsigned());
        var session = ReadGuid(ref reader);
        var id = ReadIdentity(ref reader, version == SuffixVersion);
        var maximumKeys = action == RangePeerAction.Plan ? int.CreateChecked(reader.Unsigned()) : 0;
        var byteBudget = action == RangePeerAction.Plan ? int.CreateChecked(reader.Unsigned()) : 0;
        var plannedKeys = action == RangePeerAction.Plan ? int.CreateChecked(reader.Unsigned()) : 0;
        var through = action == RangePeerAction.Plan ? ReadBoundary(ref reader) : null;
        var record = reader.Boolean() ? ReadRecord(ref reader, id) : null;

        var bytes = reader.Bytes(out _);
        var frame = new RangePeerFrame
        {
            Action = action,
            Group = group,
            Identity = id,
            Record = record,
            Term = term,
            Part = part,
            Length = length,
            Session = session,
            Bytes = bytes,
            Precopy = precopy,
            MaximumKeys = maximumKeys,
            ByteBudget = byteBudget,
            PlannedKeys = plannedKeys,
            Through = through,
        };

        return frame.IsMalformed(reader.Remaining) ? throw new InvalidDataException("Malformed range peer frame.") : frame;
    }

    private static RangePeerAction ReadAction(byte tag) => tag switch
    {
        1 => RangePeerAction.Read,
        2 => RangePeerAction.Append,
        3 => RangePeerAction.Export,
        4 => RangePeerAction.Plan,
        5 => RangePeerAction.ExportTooLarge,
        6 => RangePeerAction.StageTooLarge,
        _ => throw new InvalidDataException("Unknown range action tag."),
    };

    private static RangeTransferIdentity ReadIdentity(ref WireReader reader, bool suffix)
    {
        var cluster = ReadGuid(ref reader);
        var plan = ReadGuid(ref reader);
        var attempt = ReadGuid(ref reader);
        var range = ReadGuid(ref reader);
        var owner = ReadGuid(ref reader);
        var target = ReadGuid(ref reader);
        var epoch = reader.Unsigned();
        var start = reader.Unsigned();
        var end = (UInt128)reader.Unsigned() + 1;
        var lower = suffix ? reader.Unsigned() : start;
        if (suffix && lower <= start)
            throw new InvalidDataException("Invalid transfer boundary.");

        var parent = new RangeRoute(range, start, end, owner, epoch);
        return new RangeTransferIdentity(
            cluster,
            plan,
            attempt,
            parent,
            lower,
            end,
            target,
            reader.Unsigned(),
            reader.Unsigned(),
            ReadBoundary(ref reader),
            ReadBoundary(ref reader));
    }

    private static RangeTransferRecord ReadRecord(ref WireReader reader, RangeTransferIdentity id)
    {
        var position = ReadPosition(ref reader);
        var step = RangeRecordTags.ReadTransfer(reader.Byte());
        var freeze = ReadPosition(ref reader);
        var sequence = int.CreateChecked(reader.Unsigned());
        var digest = reader.Text();
        var chunk = reader.Bytes(out _);
        var invalid = chunk.Length > ImageChunkBytes || digest.Length != 64 || !HandoffBoundary.IsHex(digest) ||
                      step is < RangeTransferStep.Freeze or > RangeTransferStep.ReleaseFence;
        var payload = chunk.IsEmpty ? default : chunk;
        return invalid
            ? throw new InvalidDataException("Invalid participant frame.")
            : new RangeTransferRecord(
                id,
                position,
                step,
                freeze,
                sequence,
                digest,
                payload,
                ReadOptionalPosition(ref reader),
                ReadOptionalPosition(ref reader),
                ReadOptionalPosition(ref reader));
    }

    private static bool ValidInterval(RangeTransferIdentity id) => id.IsValid() && id.End == id.Parent.End &&
                                                                 (id.Start == id.Parent.Start || id is { After: null, Through: null });

    private static void WriteIdentity(ref WireWriter writer, RangeTransferIdentity id, bool suffix)
    {
        if (id.End != id.Parent.End)
            throw new InvalidDataException("A range transfer must end at the parent boundary.");

        WriteGuid(ref writer, id.Cluster);
        WriteGuid(ref writer, id.Plan);
        WriteGuid(ref writer, id.Attempt);
        WriteGuid(ref writer, id.Parent.Id);
        WriteGuid(ref writer, id.Parent.Owner);
        WriteGuid(ref writer, id.Target);
        writer.Unsigned(id.Parent.Epoch);
        writer.Unsigned(id.Parent.Start);
        writer.Unsigned(checked((ulong)(id.Parent.End - 1)));
        if (suffix)
            writer.Unsigned(id.Start);
        writer.Unsigned(id.SourceConfiguration);
        writer.Unsigned(id.TargetConfiguration);
        WriteBoundary(ref writer, id.After);
        WriteBoundary(ref writer, id.Through);
    }

    private bool IsMalformed(int remaining) => !ValidInterval(Identity) || (Group != Identity.Parent.Owner && Group != Identity.Target) ||
                                               Action is < RangePeerAction.Read or > RangePeerAction.StageTooLarge ||
                                               (Action == RangePeerAction.Plan && (MaximumKeys is <= 0 or > MaximumPlannedKeys ||
                                                                                   ByteBudget is < ImageChunkBytes or > ReplicaTransferOptions.EntryBatchTargetBytes)) ||
                                               (Action == RangePeerAction.StageTooLarge && (Part != 0 || !Bytes.IsEmpty || Length != 0 || Precopy || Record != null || Term == 0 ||
                                                                                            Session != Guid.Empty || Group != Identity.Target)) ||
                                               (Action == RangePeerAction.ExportTooLarge && (Part != 0 || !Bytes.IsEmpty || Length != 0 || Precopy ||
                                                                                             Record is not { Step: RangeTransferStep.Freeze } || Term == 0 ||
                                                                                             Session == Guid.Empty || Group != Identity.Parent.Owner)) ||
                                               (Through != null && !(Identity with { Through = Through }).IsValid()) || Bytes.Length > ImageChunkBytes || remaining != 0;
}
