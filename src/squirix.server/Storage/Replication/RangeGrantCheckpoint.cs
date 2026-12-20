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
            writer.Unsigned((ulong)grant.Capacity);
            writer.Unsigned((ulong)grant.Initial);
            writer.Unsigned((ulong)grant.Effective);
            writer.Unsigned((ulong)grant.Charged);
            writer.ItemCount(grant.Occupied.Length, Limit / 20);
            foreach (var occupied in grant.Occupied)
            {
                WriteGuid(ref writer, occupied.Attempt);
                WritePosition(ref writer, occupied.Position);
                writer.Byte((byte)occupied.Step);
                writer.Unsigned((ulong)occupied.Units);
                Require(writer.Written <= Limit);
            }

            writer.ItemCount(grant.History.Length, Limit / 48);
            foreach (var move in grant.History)
            {
                WriteGuid(ref writer, move.Attempt);
                WriteGuid(ref writer, move.Donor);
                writer.Unsigned(move.DonorRevision);
                WriteGuid(ref writer, move.Recipient);
                writer.Unsigned(move.RecipientRevision);
                writer.Unsigned((ulong)move.Units);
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
            int count = reader.ItemCount(reader.Remaining / 8);
            var grants = new List<RangeGrantState>();
            for (int i = 0; i < count; i++)
            {
                var cache = reader.Text();
                ulong configuration = reader.Unsigned();
                int capacity = int.CreateChecked(reader.Unsigned());
                int initial = int.CreateChecked(reader.Unsigned());
                int effective = int.CreateChecked(reader.Unsigned());
                int charged = int.CreateChecked(reader.Unsigned());
                var occupied = new List<RangeOccupiedMove>();
                int movements = reader.ItemCount(reader.Remaining / 20);
                for (int j = 0; j < movements; j++)
                {
                    occupied.Add(new RangeOccupiedMove(ReadGuid(ref reader), ReadPosition(ref reader),
                        (RangeTransferStep)reader.Byte(), int.CreateChecked(reader.Unsigned())));
                }

                int length = reader.ItemCount(reader.Remaining / 48);
                var history = new List<RangeGrantOperation>();
                for (int j = 0; j < length; j++)
                {
                    history.Add(new RangeGrantOperation(
                        ReadGuid(ref reader), ReadGuid(ref reader), reader.Unsigned(), ReadGuid(ref reader), reader.Unsigned(),
                        int.CreateChecked(reader.Unsigned()), reader.Boolean() ? reader.Text() : null, ReadPosition(ref reader),
                        ReadOptionalPosition(ref reader), ReadOptionalPosition(ref reader), ReadOptionalPosition(ref reader),
                        ReadOptionalPosition(ref reader), reader.Boolean(), ReadOptionalPosition(ref reader), ReadPosition(ref reader))
                    {
                        Refusal = ReadOptionalPosition(ref reader),
                    });
                }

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

    private static void Validate(Guid group, HandoffLogPosition applied, RangeGrantState[] grants)
    {
        Require(group != Guid.Empty && group != Guid.AllBitsSet && applied.IsValid());
        var caches = new HashSet<string>(StringComparer.Ordinal);
        var attempts = new HashSet<Guid>();
        foreach (var grant in grants)
        {
            Require(!string.IsNullOrWhiteSpace(grant.Cache) && caches.Add(grant.Cache) && grant.Configuration > 0 &&
                    (grant.Capacity > 0 || (grant.Capacity == 0 && grant.History.Length == 0)) &&
                    grant.Initial >= 0 && grant.Initial <= grant.Capacity &&
                    grant.Charged >= 0 && grant.Charged <= grant.Effective);
            _ = RangeOccupiedMove.Validate(grant, applied);
            int occupied = 0;
            long balance = grant.Initial;
            RangeGrantOperation? previous = null;
            ulong revision = 0;
            foreach (var move in grant.History)
            {
                bool donor = move.Donor == group;
                Require(move.Attempt != Guid.Empty && attempts.Add(move.Attempt) && move.Donor != move.Recipient &&
                        move.Donor != Guid.AllBitsSet && move.Recipient != Guid.AllBitsSet && (donor || move.Recipient == group) &&
                        move.DonorRevision < ulong.MaxValue && move.RecipientRevision < ulong.MaxValue &&
                        (donor ? move.DonorRevision : move.RecipientRevision) == revision &&
                        move.Units > 0 && move.Units <= grant.Capacity && move.Reservation.IsValid() && Within(move.Applied, applied));
                ValidateProofs(move, donor);
                // Interleave occupied and unused movements at their local log positions. A later
                // incoming key must never be able to fund an earlier debit on this group.
                var start = donor ? move.Refusal ?? move.Debit ?? move.Applied :
                    move.Aborted ? move.Applied : move.Settlement ?? move.Applied;
                if (previous != null)
                    Require(previous.Settled && start.Follows(previous.Applied) && move.Reservation.Follows(previous.Decision!.Value));
                ApplyOccupiedBefore(start);
                if (donor && move.Refusal == null)
                {
                    Require(balance >= move.Units);
                    if (move.Debit != null && !(move.Aborted && move.Settled))
                        balance -= move.Units;
                }
                else if (move.Settled && !move.Aborted)
                {
                    balance += move.Units;
                    Require(balance <= grant.Capacity);
                }

                if (occupied < grant.Occupied.Length)
                    Require(grant.Occupied[occupied].Position.Follows(move.Applied));
                previous = move;
                revision++;
            }

            ApplyOccupiedBefore(null);
            Require(balance == grant.Effective && balance <= grant.Capacity);

            void ApplyOccupiedBefore(HandoffLogPosition? before)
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
        }
    }

    private static void ValidateProofs(RangeGrantOperation move, bool donor)
    {
        if (move.Refusal is { } refusal)
            Require(donor && move.Key == null && move.Debit == null && move.Settlement == null &&
                refusal.IsValid() && (move.Decision == null ? move.Applied == refusal : move.Aborted && move.Applied.Follows(refusal)));

        if (move.Key == null)
        {
            Require(move.Freeze == null && move.Seal == null && move.Donor != Guid.Empty && move.Recipient != Guid.Empty);
            if (move.Refusal == null)
            {
                Require(!move.Aborted && move.Debit != null);
                if (donor)
                    Require(move.Decision == null ? move.Applied == move.Debit :
                        move.Settlement != null && move.Applied.Follows(move.Debit!.Value));
                else
                    Require(move.Settlement == move.Applied && move.Decision != null);
            }
        }
        else
            Require(move.Units == 1 && move.Donor != Guid.Empty && move.Recipient != Guid.Empty &&
                    !string.IsNullOrWhiteSpace(move.Key) && move.Key.Length <= 1024);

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

        if (move.Decision is { } decision)
            Require(decision.Follows(move.Reservation) &&
                    (move.Aborted || (move.Debit != null && (move.Key == null || move.Seal != null))));
        else
            Require(!move.Aborted);

        if (move.Settlement is { } settlement)
        {
            Require(move.Decision != null && move.Debit != null && settlement.IsValid());
            if (move.Aborted)
                Require(settlement.Follows(move.Debit!.Value));
            else if (move.Seal is { } ready)
                Require(settlement.Follows(ready));

            if (donor == move.Aborted)
                Require(Within(settlement, move.Applied));
        }
    }

    private static bool Within(HandoffLogPosition position, HandoffLogPosition through) =>
        position.IsValid() && (position == through || through.Follows(position));

    private static void Require(bool valid)
    {
        if (!valid)
            throw new InvalidDataException("Invalid range grant history or applied position.");
    }
}
