using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Runtime.Contracts;
using static Squirix.Server.Runtime.Contracts.HandoffFields;

namespace Squirix.Server.Cluster.Transport;

internal interface IRangeGrantHandler
{
    Task<RangeGrantFrame?> ExecuteGrantAsync(string peer, RangeGrantFrame request, CancellationToken token);
}

/// <summary>The local committed catalog supplies the namespace, participants and amount.</summary>
internal sealed class RangeGrantFrame : WireMessage
{
    internal static WireParser<RangeGrantFrame> Parser { get; } = new(Read);

    internal required Guid Cluster { get; init; }
    internal required Guid Group { get; init; }
    internal required Guid Attempt { get; init; }
    internal required ulong Reservation { get; init; }
    internal required ulong Decision { get; init; }
    internal required ulong CreditedAt { get; init; }
    internal ulong Term { get; init; }
    internal RangeGrantResult? Record { get; init; }

    internal bool IsRequest => Record == null && Term == 0 && ValidIdentity();

    internal RangeGrantDecision? Find(CatalogCheckpoint? state)
    {
        if (!IsRequest || state?.Ranges == null || state.ClusterId != Cluster)
            return null;

        var proof = RangeGrantLedger.Find(state.Ranges.Metadata, Attempt);
        return proof != null && proof.Released == null && proof.NextGroup == Group &&
            proof.Reservation.Index == Reservation && (proof.Decision?.Index ?? 0) == Decision &&
            proof.CreditedAt == CreditedAt ? proof : null;
    }

    internal override void Encode(ref WireWriter writer)
    {
        Validate();
        writer.Raw("SQR3"u8);
        writer.Byte(1);
        writer.Byte((byte)'Q');
        WriteGuid(ref writer, Cluster);
        WriteGuid(ref writer, Group);
        WriteGuid(ref writer, Attempt);
        writer.Unsigned(Reservation);
        writer.Unsigned(Decision);
        writer.Unsigned(CreditedAt);
        writer.Unsigned(Term);
        if (Record is { } result)
        {
            WritePosition(ref writer, result.Position);
            writer.Boolean(result.Refused);
        }
    }

    private static RangeGrantFrame Read(ref WireReader reader)
    {
        if (reader.Remaining > 512 || !reader.ReadBytes(4, out _).Span.SequenceEqual("SQR3"u8) ||
            reader.Byte() != 1 || reader.Byte() != (byte)'Q')
            throw new InvalidDataException("Invalid range grant envelope.");

        var cluster = ReadGuid(ref reader);
        var group = ReadGuid(ref reader);
        var attempt = ReadGuid(ref reader);
        var frame = new RangeGrantFrame
        {
            Cluster = cluster,
            Group = group,
            Attempt = attempt,
            Reservation = reader.Unsigned(),
            Decision = reader.Unsigned(),
            CreditedAt = reader.Unsigned(),
            Term = reader.Unsigned(),
            Record = reader.Remaining == 0 ? null : new RangeGrantResult(attempt, group, ReadPosition(ref reader), reader.Boolean()),
        };
        if (reader.Remaining != 0)
            throw new InvalidDataException("Trailing grant evidence.");
        frame.Validate();
        return frame;
    }

    private bool ValidIdentity() => Cluster != Guid.Empty && Group != Guid.Empty && Group != Guid.AllBitsSet && Attempt != Guid.Empty &&
        Reservation > 0 && (Decision == 0 || Decision > Reservation) && (CreditedAt == 0 || (Decision != 0 && CreditedAt > Decision));

    private void Validate()
    {
        if (IsRequest)
            return;

        if (!ValidIdentity() || Record is not { } item || Term < item.Position.Term || Term == 0 ||
            !item.Position.IsValid() || item.Group != Group || item.Attempt != Attempt)
            throw new InvalidDataException("Grant reply does not match its catalog positions.");
    }
}
