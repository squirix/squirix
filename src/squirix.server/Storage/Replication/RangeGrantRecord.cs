using System;
using System.Buffers;
using System.IO;
using Squirix.Networking.Scurry;
using Squirix.Server.Runtime.Contracts;
using Squirix.Transport.Wire.Primitives;
using static Squirix.Server.Runtime.Contracts.HandoffFields;

namespace Squirix.Server.Storage.Replication;

/// <summary>One committed participant step, bound to the exact predecessor in the catalog.</summary>
/// <param name="Cluster">The cluster identifier.</param>
/// <param name="Proof">The catalog decision authorizing this step.</param>
/// <param name="Refused">Whether the donor refused the request.</param>
/// <param name="Position">The committed log position.</param>
internal sealed record RangeGrantRecord(Guid Cluster, RangeGrantDecision Proof, bool Refused, HandoffLogPosition Position)
{
    private const byte Marker = 0x82;

    internal Guid Group => Proof.NextGroup;

    internal ulong Configuration => Group == Proof.Intent.Donor ? Proof.Intent.DonorConfiguration : Proof.Intent.RecipientConfiguration;

    internal static bool HasMarker(ReadOnlySpan<byte> payload) =>
        payload.Length >= 8 && payload.StartsWith("SQR3"u8) && payload[7] == Marker;

    internal static RangeGrantRecord Decode(ReadOnlySpan<byte> bytes)
    {
        if (!HasMarker(bytes) || bytes[4] != 1 || bytes[5] != 10 || bytes[6] != RangePartitioner.Version)
            throw new InvalidDataException("Invalid range grant header.");

        try
        {
            var reader = new WireReader(bytes[8..]);
            var cluster = ReadGuid(ref reader);
            var position = ReadPosition(ref reader);
            var intent = new RangeGrantIntent(
                ReadGuid(ref reader),
                reader.Text(),
                ReadGuid(ref reader),
                ReadGuid(ref reader),
                int.CreateChecked(reader.Unsigned()),
                reader.Unsigned(),
                reader.Unsigned(),
                reader.Unsigned(),
                reader.Unsigned());
            var proof = new RangeGrantDecision(
                intent,
                ReadPosition(ref reader),
                ReadOptionalPosition(ref reader),
                ReadOptionalPosition(ref reader),
                reader.Boolean(),
                ReadOptionalPosition(ref reader))
            { CreditedAt = reader.Unsigned() };
            var item = new RangeGrantRecord(cluster, proof, reader.Boolean(), position);
            if (reader.Remaining != 0)
                throw new InvalidDataException("Trailing range grant bytes.");
            item.Validate();
            return item;
        }
        catch (Exception error) when (error is ArgumentException or OverflowException)
        {
            throw new InvalidDataException("Malformed range grant.", error);
        }
    }

    internal byte[] Encode()
    {
        Validate();
        var output = new ArrayBufferWriter<byte>();
        var writer = new WireWriter(output);
        writer.Raw("SQR3"u8);
        writer.Byte(1);
        writer.Byte(10);
        writer.Byte(RangePartitioner.Version);
        writer.Byte(Marker);
        WriteGuid(ref writer, Cluster);
        WritePosition(ref writer, Position);
        var intent = Proof.Intent;
        WriteGuid(ref writer, intent.Attempt);
        writer.Text(intent.Cache);
        WriteGuid(ref writer, intent.Donor);
        WriteGuid(ref writer, intent.Recipient);
        writer.Unsigned(ulong.CreateChecked(intent.Units));
        writer.Unsigned(intent.DonorConfiguration);
        writer.Unsigned(intent.RecipientConfiguration);
        writer.Unsigned(intent.DonorRevision);
        writer.Unsigned(intent.RecipientRevision);
        WritePosition(ref writer, Proof.Reservation);
        WriteOptionalPosition(ref writer, Proof.DonorResult);
        WriteOptionalPosition(ref writer, Proof.Decision);
        writer.Boolean(Proof.Aborted);
        WriteOptionalPosition(ref writer, Proof.Credit);
        writer.Unsigned(Proof.CreditedAt);
        writer.Boolean(Refused);
        return WireReader.CopyBytes(output.WrittenSpan);
    }

    internal void Validate()
    {
        var intent = Proof.Intent;
        if (Cluster == Guid.Empty || Cluster == Guid.AllBitsSet || !intent.IsValid() ||
            !Position.IsValid() || Position.Index <= Configuration || !Proof.Reservation.IsValid() || Proof.Released != null ||
            Proof.ClosedAt != 0 || (Proof.Credit == null) != (Proof.CreditedAt == 0))
            throw new InvalidDataException("Invalid grant identity or configuration.");

        if (Proof.Decision is not { } decision)
        {
            if (Proof.DonorResult != null || Proof.Aborted || Proof.Credit != null)
                throw new InvalidDataException("Unexpected grant proof before the donor step.");
            return;
        }

        if (!decision.Follows(Proof.Reservation) || Proof.DonorResult is not { } donor ||
            !donor.IsValid() || donor.Index <= intent.DonorConfiguration || Refused != Proof.Aborted ||
            (Proof.Credit is { } credit && (Proof.Aborted || Proof.CreditedAt <= decision.Index ||
                !credit.IsValid() || credit.Index <= intent.RecipientConfiguration)) ||
            (Group == intent.Donor && !Position.Follows(in donor)))
            throw new InvalidDataException("Invalid grant decision or settlement.");
    }
}
