using System;
using System.Buffers;
using System.Collections.Generic;
using System.IO;
using Squirix.Networking.Scurry;
using Squirix.Server.Runtime.Contracts;
using static Squirix.Server.Runtime.Contracts.HandoffFields;

namespace Squirix.Server.Storage.Replication;

/// <summary>Group grant section of a v13 snapshot. Reconcile cross-log positions with the catalog before reusing disputed units.</summary>
internal static class RangeGrantCheckpoint
{
    private const byte Version = 2;
    private const int Limit = GroupSnapshotStore.DefaultMaxSnapshotBytes;

    internal static byte[] Pack(Guid group, HandoffLogPosition applied, RangeGrantState[] grants)
    {
        Validate(group, applied, grants);
        var buffer = new ArrayBufferWriter<byte>();
        var writer = new WireWriter(buffer);
        writer.Byte(Version);
        WriteGuid(ref writer, group);
        WritePosition(ref writer, applied);
        writer.ItemCount(grants.Length, Limit / 8);
        foreach (var grant in grants)
        {
            writer.Text(grant.Cache);
            writer.Unsigned(grant.Configuration);
            writer.Unsigned(ulong.CreateChecked(grant.Capacity));
            writer.Unsigned(ulong.CreateChecked(grant.Initial));
            writer.Unsigned(ulong.CreateChecked(grant.Effective));
            writer.Unsigned(ulong.CreateChecked(grant.Charged));
            writer.ItemCount(grant.Occupied.Length, Limit / 20);
            foreach (var occupied in grant.Occupied)
            {
                WriteGuid(ref writer, occupied.Attempt);
                WritePosition(ref writer, occupied.Position);
                writer.Byte(RangeRecordTags.Encode(occupied.Step));
                writer.Unsigned(ulong.CreateChecked(occupied.Units));
                Require(writer.Written <= Limit);
            }

            writer.ItemCount(grant.History.Length, Limit / 48);
            foreach (var move in grant.History)
                WriteOperation(ref writer, move);
        }

        Require(buffer.WrittenCount <= Limit);
        return WireReader.CopyBytes(buffer.WrittenSpan);
    }

    internal static RangeGrantState[] Unpack(Guid group, HandoffLogPosition applied, ReadOnlySpan<byte> image)
    {
        Require(image.Length <= Limit);
        try
        {
            var reader = new WireReader(image);
            Require(reader.Byte() == Version && ReadGuid(ref reader) == group && ReadPosition(ref reader) == applied);
            var count = reader.ItemCount(reader.Remaining / 8);
            var grants = new List<RangeGrantState>();
            for (var i = 0; i < count; i++)
            {
                var cache = reader.Text();
                var configuration = reader.Unsigned();
                var capacity = int.CreateChecked(reader.Unsigned());
                var initial = int.CreateChecked(reader.Unsigned());
                var effective = int.CreateChecked(reader.Unsigned());
                var charged = int.CreateChecked(reader.Unsigned());
                var occupied = new List<RangeOccupiedMove>();
                var movements = reader.ItemCount(reader.Remaining / 20);
                for (var j = 0; j < movements; j++)
                {
                    occupied.Add(new RangeOccupiedMove(
                        ReadGuid(ref reader),
                        ReadPosition(ref reader),
                        ReadOccupiedStep(reader.Byte()),
                        int.CreateChecked(reader.Unsigned())));
                }

                var length = reader.ItemCount(reader.Remaining / 48);
                var history = new List<RangeGrantOperation>();
                for (var j = 0; j < length; j++)
                    history.Add(ReadOperation(ref reader));

                grants.Add(new RangeGrantState(cache, configuration, capacity, initial, effective, charged, [.. history]) { Occupied = [.. occupied] });
            }

            Require(reader.Remaining == 0);
            RangeGrantState[] result = [.. grants];
            Validate(group, applied, result);
            return result;
        }
        catch (Exception error) when (error is ArgumentException or OverflowException)
        {
            throw new InvalidDataException("Malformed grant checkpoint.", error);
        }
    }

    private static void WriteOperation(ref WireWriter writer, RangeGrantOperation move)
    {
        WriteGuid(ref writer, move.Attempt);
        WriteGuid(ref writer, move.Donor);
        writer.Unsigned(move.DonorRevision);
        WriteGuid(ref writer, move.Recipient);
        writer.Unsigned(move.RecipientRevision);
        writer.Unsigned(ulong.CreateChecked(move.Units));
        writer.Boolean(move.Key != null);
        if (move.Key != null)
            writer.Text(move.Key);

        WritePosition(ref writer, move.Reservation);
        WriteOptionalPosition(ref writer, move.Freeze);
        WriteOptionalPosition(ref writer, move.Debit);
        WriteOptionalPosition(ref writer, move.Seal);
        WriteOptionalPosition(ref writer, move.Decision);
        writer.Boolean(move.Aborted);
        WriteOptionalPosition(ref writer, move.Settlement);
        WritePosition(ref writer, move.Applied);
        WriteOptionalPosition(ref writer, move.Refusal);
        Require(writer.Written <= Limit);
    }

    private static RangeTransferStep ReadOccupiedStep(byte tag) => tag switch
    {
        1 => RangeTransferStep.Freeze,
        4 => RangeTransferStep.Activate,
        8 => RangeTransferStep.ReleaseFence,

        // RangeOccupiedMove.Validate rejects unknown steps after the complete checkpoint is decoded.
        _ => default,
    };

    private static RangeGrantOperation ReadOperation(ref WireReader reader)
    {
        return new RangeGrantOperation(
            ReadGuid(ref reader),
            ReadGuid(ref reader),
            reader.Unsigned(),
            ReadGuid(ref reader),
            reader.Unsigned(),
            int.CreateChecked(reader.Unsigned()),
            reader.Boolean() ? reader.Text() : null,
            ReadPosition(ref reader),
            ReadOptionalPosition(ref reader),
            ReadOptionalPosition(ref reader),
            ReadOptionalPosition(ref reader),
            ReadOptionalPosition(ref reader),
            reader.Boolean(),
            ReadOptionalPosition(ref reader),
            ReadPosition(ref reader))
        {
            Refusal = ReadOptionalPosition(ref reader),
        };
    }

    private static void Validate(Guid group, HandoffLogPosition applied, RangeGrantState[] grants)
    {
        Require(group != Guid.Empty && group != Guid.AllBitsSet && applied.IsValid());
        var caches = new HashSet<string>(StringComparer.Ordinal);
        var attempts = new HashSet<Guid>();
        foreach (var grant in grants)
        {
            Require(!string.IsNullOrWhiteSpace(grant.Cache) && caches.Add(grant.Cache) && grant.Configuration > 0 &&
                    (grant.Capacity > 0 || grant is { Capacity: 0, History.Length: 0 }) &&
                    grant.Initial >= 0 && grant.Initial <= grant.Capacity &&
                    grant.Charged >= 0 && grant.Charged <= grant.Effective);
            _ = RangeOccupiedMove.Validate(grant, applied);
            ValidateHistory(group, applied, grant, attempts);
        }
    }

    private static void ValidateHistory(Guid group, HandoffLogPosition applied, RangeGrantState grant, HashSet<Guid> attempts)
    {
        var occupied = 0;
        long balance = grant.Initial;
        RangeGrantOperation? previous = null;
        ulong revision = 0;
        foreach (var move in grant.History)
        {
            var donor = move.Donor == group;
            ValidateMove(group, applied, grant, attempts, move, revision, donor);
            ValidateProofs(move, donor);

            // Interleave occupied and unused movements at their local log positions. A later
            // incoming key must never be able to fund an earlier debit on this group.
            var start = StartPosition(move, donor);
            if (previous != null)
                Require(previous.Settled && start.Follows(previous.Applied) && move.Reservation.Follows(previous.Decision!.Value));
            ApplyOccupiedBefore(grant, previous, start, ref occupied, ref balance);
            balance = ApplyMove(grant, move, donor, balance);

            if (occupied < grant.Occupied.Length)
                Require(grant.Occupied[occupied].Position.Follows(move.Applied));
            previous = move;
            revision++;
        }

        ApplyOccupiedBefore(grant, previous, null, ref occupied, ref balance);
        Require(balance == grant.Effective && balance <= grant.Capacity);
    }

    private static void ValidateMove(
        Guid group,
        HandoffLogPosition applied,
        RangeGrantState grant,
        HashSet<Guid> attempts,
        RangeGrantOperation move,
        ulong revision,
        bool donor)
    {
        Require(move.Attempt != Guid.Empty && attempts.Add(move.Attempt) && move.Donor != move.Recipient &&
                move.Donor != Guid.AllBitsSet && move.Recipient != Guid.AllBitsSet && (donor || move.Recipient == group) &&
                move is { DonorRevision: < ulong.MaxValue, RecipientRevision: < ulong.MaxValue } &&
                (donor ? move.DonorRevision : move.RecipientRevision) == revision &&
                move.Units > 0 && move.Units <= grant.Capacity && move.Reservation.IsValid() && Within(move.Applied, applied));
    }

    private static HandoffLogPosition StartPosition(RangeGrantOperation move, bool donor) => donor switch
    {
        true => move.Refusal ?? move.Debit ?? move.Applied,
        false when move.Aborted => move.Applied,
        _ => move.Settlement ?? move.Applied,
    };

    private static long ApplyMove(RangeGrantState grant, RangeGrantOperation move, bool donor, long balance)
    {
        if (donor && move.Refusal == null)
        {
            Require(balance >= move.Units);
            if (move.Debit != null && !(move is { Aborted: true, Settled: true }))
                balance -= move.Units;
        }
        else if (move is { Settled: true, Aborted: false })
        {
            balance += move.Units;
            Require(balance <= grant.Capacity);
        }

        return balance;
    }

    private static void ApplyOccupiedBefore(
        RangeGrantState grant,
        RangeGrantOperation? previous,
        HandoffLogPosition? before,
        ref int occupied,
        ref long balance)
    {
        while (occupied < grant.Occupied.Length)
        {
            var item = grant.Occupied[occupied];
            if (before is { } stop && !stop.Follows(item.Position))
                break;

            Require(previous == null || item.Position.Follows(previous.Applied));
            balance += item.Step == RangeTransferStep.Freeze ? -item.Units : item.Units;
            Require(balance >= 0 && balance <= grant.Capacity);
            occupied++;
        }
    }

    private static void ValidateProofs(RangeGrantOperation move, bool donor)
    {
        if (move.Refusal is { } refusal)
        {
            Require(donor && move.Key == null && move.Debit == null && move.Settlement == null &&
                refusal.IsValid() && (move.Decision == null ? move.Applied == refusal : move.Aborted && move.Applied.Follows(in refusal)));
        }

        if (move.Key == null)
        {
            ValidateUnused(move, donor);
        }
        else
        {
            Require(move.Units == 1 && move.Donor != Guid.Empty && move.Recipient != Guid.Empty &&
                    !string.IsNullOrWhiteSpace(move.Key) && move.Key.Length <= 1024);
        }

        ValidateMovementPositions(move, donor);
        ValidateSettlement(move, donor);
    }

    private static void ValidateUnused(RangeGrantOperation move, bool donor)
    {
        Require(move.Freeze == null && move.Seal == null && move.Donor != Guid.Empty && move.Recipient != Guid.Empty);
        if (move.Refusal == null)
        {
            Require(move is { Aborted: false, Debit: not null });
            if (donor)
            {
                Require(move.Decision == null
                    ? move.Applied == move.Debit
                    : move.Settlement != null && move.Applied.Follows(move.Debit!.Value));
            }
            else
            {
                Require(move.Settlement == move.Applied && move.Decision != null);
            }
        }
    }

    private static void ValidateMovementPositions(RangeGrantOperation move, bool donor)
    {
        if (move.Freeze is { } freeze)
            Require(freeze.IsValid() && (!donor || Within(freeze, move.Applied)));

        if (move.Debit is { } debit)
        {
            Require(debit.IsValid() && (!donor || Within(debit, move.Applied)));
            if (move.Key != null)
                Require(move.Freeze is { } fence && Within(fence, debit));
        }

        if (move.Seal is { } seal)
            Require(move.Debit != null && seal.IsValid() && (donor || Within(seal, move.Applied)));
    }

    private static void ValidateSettlement(RangeGrantOperation move, bool donor)
    {
        if (move.Decision is { } decision)
        {
            Require(decision.Follows(move.Reservation) &&
                    (move.Aborted || (move.Debit != null && (move.Key == null || move.Seal != null))));
        }
        else
        {
            Require(!move.Aborted);
        }

        if (move.Settlement is { } settlement)
        {
            Require(move is { Decision: not null, Debit: not null } && settlement.IsValid());
            if (move.Aborted)
                Require(settlement.Follows(move.Debit!.Value));
            else if (move.Seal is { } ready)
                Require(settlement.Follows(in ready));

            if (donor == move.Aborted)
                Require(Within(settlement, move.Applied));
        }
    }

    private static bool Within(HandoffLogPosition position, HandoffLogPosition through) =>
        position.IsValid() && (position == through || through.Follows(in position));

    private static void Require(bool valid)
    {
        if (!valid)
            throw new InvalidDataException("Invalid range grant history or applied position.");
    }
}
