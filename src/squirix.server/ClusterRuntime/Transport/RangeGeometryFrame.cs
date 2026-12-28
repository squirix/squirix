using System;
using System.IO;
using Squirix.Networking.Scurry;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Runtime.Contracts;
using static Squirix.Server.Runtime.Contracts.HandoffFields;

namespace Squirix.Server.ClusterRuntime.Transport;

/// <summary>Only the catalog identifies the split. A caller cannot supply replacement ranges or a barrier.</summary>
internal sealed class RangeGeometryFrame : WireMessage
{
    internal static WireParser<RangeGeometryFrame> Parser { get; } = new(Read);

    internal required Guid Attempt { get; init; }

    internal required Guid Cluster { get; init; }

    internal required ulong Decision { get; init; }

    internal required Guid Group { get; init; }

    internal bool IsRequest => Record == null && Term == 0 && Separable == null && ValidIdentity();

    internal required ulong Published { get; init; }

    internal RangeGeometryRecord? Record { get; init; }

    internal required ulong Reservation { get; init; }

    /// <summary>Gets or initializes the observed split eligibility. Only the catalog can commit or abort the change.</summary>
    internal bool? Separable { get; init; }

    internal ulong Term { get; init; }

    internal override void Encode(ref WireWriter writer)
    {
        Validate();
        writer.Raw("SQR3"u8);
        writer.Byte(2);
        writer.Byte("G"u8[0]);
        WriteGuid(ref writer, Cluster);
        WriteGuid(ref writer, Group);
        WriteGuid(ref writer, Attempt);
        writer.Unsigned(Reservation);
        writer.Unsigned(Decision);
        writer.Unsigned(Published);
        writer.Unsigned(Term);
        writer.Byte(Separable switch { true => 1, false => 2, null => 0 });
        if (Record != null)
            writer.Raw(Record.Encode());
    }

    internal RangeDecision? Find(CatalogCheckpoint? state)
    {
        if (!IsRequest || state?.Ranges == null || state.ClusterId != Cluster)
            return null;

        foreach (var proof in state.Ranges.Metadata.Decisions)
        {
            if (proof.Change.Attempt == Attempt && !proof.Change.IsTransfer && proof.Released == 0 && proof.Change.Parents[0].Owner == Group && proof.Reservation == Reservation &&
                proof.Decision == Decision && proof.Published == Published)
                return proof;
        }

        return null;
    }

    private static RangeGeometryFrame Read(ref WireReader reader)
    {
        if (reader.Remaining > 512 || !reader.ReadBytes(4, out _).Span.SequenceEqual("SQR3"u8) || reader.Byte() != 2 || reader.Byte() != "G"u8[0])
            throw new InvalidDataException("Invalid range geometry envelope.");

        var frame = new RangeGeometryFrame
        {
            Cluster = ReadGuid(ref reader),
            Group = ReadGuid(ref reader),
            Attempt = ReadGuid(ref reader),
            Reservation = reader.Unsigned(),
            Decision = reader.Unsigned(),
            Published = reader.Unsigned(),
            Term = reader.Unsigned(),
            Separable = reader.Byte() switch
            {
                0 => null,
                1 => true,
                2 => false,
                _ => throw new InvalidDataException("Invalid split observation."),
            },
            Record = reader.Remaining == 0 ? null : RangeGeometryRecord.Decode(reader.TailBytes(out _).Span),
        };
        frame.Validate();
        return frame;
    }

    private bool ValidIdentity() => Cluster != Guid.Empty && Group != Guid.Empty && Group != Guid.AllBitsSet && Attempt != Guid.Empty && Reservation > 0 &&
                                    (Decision == 0 || Decision > Reservation) && (Published == 0 || (Decision != 0 && Published > Decision));

    private void Validate()
    {
        if (IsRequest)
            return;

        if (!ValidIdentity() || Record is not { } item || Term < item.Position.Term || Term == 0 ||
            (Separable != null && (item.Step != RangeGeometryStep.Fence || item.Change.Successors.Length != 2)) || item.Cluster != Cluster || item.Group != Group ||
            item.Change.Attempt != Attempt || item.Reservation != Reservation || item.Decision.Index != Decision || item.Publication.Index != Published)
            throw new InvalidDataException("Geometry reply does not match its catalog positions.");
    }
}
