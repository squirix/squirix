using System;
using System.IO;
using Squirix.Networking.Scurry;
using Squirix.Server.ClusterRuntime.Dynamic;
using static Squirix.Server.Runtime.Contracts.HandoffFields;

namespace Squirix.Server.ClusterRuntime.Transport;

/// <summary>Bind the response to one probe, the committed intent, assignment and authenticated responder.</summary>
internal sealed class RangeLeadershipFrame : WireMessage
{
    internal static WireParser<RangeLeadershipFrame> Parser { get; } = new(Read);

    /// <summary>Gets or initializes the candidate incarnation for a read-only preflight. Intent then identifies the group.</summary>
    internal Guid Candidate { get; init; }

    internal required Guid Cluster { get; init; }

    internal required ulong Configuration { get; init; }

    internal required Guid Intent { get; init; }

    internal ulong ObservedTerm { get; init; }

    internal required Guid Probe { get; init; }

    internal bool RequestElection { get; init; }

    internal required ulong Revision { get; init; }

    internal override void Encode(ref WireWriter writer)
    {
        Validate();
        writer.Raw("SQR3"u8);
        writer.Byte(byte.CreateChecked(Candidate == Guid.Empty ? 1 : 2));
        writer.Byte("L"u8[0]);
        WriteGuid(ref writer, Cluster);
        WriteGuid(ref writer, Intent);
        WriteGuid(ref writer, Probe);
        writer.Unsigned(Revision);
        writer.Unsigned(Configuration);
        writer.Boolean(RequestElection);
        writer.Unsigned(ObservedTerm);
        if (Candidate != Guid.Empty)
            WriteGuid(ref writer, Candidate);
    }

    internal RangePlacementIntent? Find(CatalogCheckpoint? state)
    {
        return Candidate != Guid.Empty || ObservedTerm != 0 || state?.Ranges?.Metadata.Placement.Pending is not { Kind: RangePlacementKind.Leader } plan ||
            state.ClusterId != Cluster || state.Revision != Revision || plan.Id != Intent ||
            RangeDecisionLedger.Configuration(state, plan.Group) != Configuration
                ? null
                : plan;
    }

    internal bool Matches(RangeLeadershipFrame reply) => ObservedTerm == 0 && reply.ObservedTerm > 0 && Cluster == reply.Cluster && Intent == reply.Intent &&
                                                         Candidate == reply.Candidate && Probe == reply.Probe && Revision == reply.Revision && Configuration == reply.Configuration &&
                                                         RequestElection == reply.RequestElection;

    internal RangeLeadershipFrame Reply(ulong term) => new()
    {
        Candidate = Candidate,
        Cluster = Cluster,
        Intent = Intent,
        Probe = Probe,
        Revision = Revision,
        Configuration = Configuration,
        RequestElection = RequestElection,
        ObservedTerm = term,
    };

    private static RangeLeadershipFrame Read(ref WireReader reader)
    {
        if (reader.Remaining > 101 || !reader.ReadBytes(4, out _).Span.SequenceEqual("SQR3"u8))
            throw new InvalidDataException("Invalid placement probe envelope.");
        var version = reader.Byte();
        if (version is not (1 or 2) || reader.Byte() != "L"u8[0])
            throw new InvalidDataException("Invalid placement probe envelope.");
        var frame = new RangeLeadershipFrame
        {
            Cluster = ReadGuid(ref reader),
            Intent = ReadGuid(ref reader),
            Probe = ReadGuid(ref reader),
            Revision = reader.Unsigned(),
            Configuration = reader.Unsigned(),
            RequestElection = reader.Boolean(),
            ObservedTerm = reader.Unsigned(),
            Candidate = version == 2 ? ReadGuid(ref reader) : Guid.Empty,
        };
        if (reader.Remaining != 0 || (version == 2 && frame.Candidate == Guid.Empty))
            throw new InvalidDataException("Trailing placement probe bytes.");
        frame.Validate();
        return frame;
    }

    private void Validate()
    {
        if ((Candidate != Guid.Empty && RequestElection) || Cluster == Guid.Empty || Intent == Guid.Empty || Probe == Guid.Empty || Revision == 0 || Configuration == 0)
            throw new InvalidDataException("Invalid placement probe identity.");
    }
}
