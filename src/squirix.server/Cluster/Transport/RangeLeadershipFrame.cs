using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster.Dynamic;
using static Squirix.Server.Runtime.Contracts.HandoffFields;

namespace Squirix.Server.Cluster.Transport;

internal interface IRangeLeadershipHandler
{
    Task<RangeLeadershipFrame?> ExecuteLeadershipAsync(string peer, RangeLeadershipFrame request, CancellationToken token);
}

/// <summary>Bind the response to one probe, the committed intent, assignment and authenticated responder.</summary>
internal sealed class RangeLeadershipFrame : WireMessage
{
    internal static WireParser<RangeLeadershipFrame> Parser { get; } = new(Read);

    internal required Guid Cluster { get; init; }
    internal required Guid Intent { get; init; }
    internal required Guid Probe { get; init; }
    internal required ulong Revision { get; init; }
    internal required ulong Configuration { get; init; }
    internal bool RequestElection { get; init; }
    internal ulong ObservedTerm { get; init; }

    internal bool Matches(RangeLeadershipFrame reply) =>
        ObservedTerm == 0 && reply.ObservedTerm > 0 && Cluster == reply.Cluster && Intent == reply.Intent &&
        Probe == reply.Probe && Revision == reply.Revision && Configuration == reply.Configuration &&
        RequestElection == reply.RequestElection;

    internal RangePlacementIntent? Find(CatalogCheckpoint? state)
    {
        if (ObservedTerm != 0 || state?.Ranges?.Metadata.Placement.Pending is not { Kind: RangePlacementKind.Leader } plan ||
            state.ClusterId != Cluster || state.Revision != Revision || plan.Id != Intent ||
            RangeDecisionLedger.Configuration(state, plan.Group) != Configuration)
            return null;
        return plan;
    }

    internal RangeLeadershipFrame Reply(ulong term) => new()
    {
        Cluster = Cluster, Intent = Intent, Probe = Probe, Revision = Revision, Configuration = Configuration,
        RequestElection = RequestElection, ObservedTerm = term,
    };

    internal override void Encode(ref WireWriter writer)
    {
        Validate();
        writer.Raw("SQR3"u8);
        writer.Byte(1);
        writer.Byte((byte)'L');
        WriteGuid(ref writer, Cluster);
        WriteGuid(ref writer, Intent);
        WriteGuid(ref writer, Probe);
        writer.Unsigned(Revision);
        writer.Unsigned(Configuration);
        writer.Boolean(RequestElection);
        writer.Unsigned(ObservedTerm);
    }

    private static RangeLeadershipFrame Read(ref WireReader reader)
    {
        if (reader.Remaining > 85 || !reader.ReadBytes(4, out _).Span.SequenceEqual("SQR3"u8) ||
            reader.Byte() != 1 || reader.Byte() != (byte)'L')
            throw new InvalidDataException("Invalid placement probe envelope.");
        var frame = new RangeLeadershipFrame
        {
            Cluster = ReadGuid(ref reader), Intent = ReadGuid(ref reader), Probe = ReadGuid(ref reader),
            Revision = reader.Unsigned(), Configuration = reader.Unsigned(),
            RequestElection = reader.Boolean(), ObservedTerm = reader.Unsigned(),
        };
        if (reader.Remaining != 0)
            throw new InvalidDataException("Trailing placement probe bytes.");
        frame.Validate();
        return frame;
    }

    private void Validate()
    {
        if (Cluster == Guid.Empty || Intent == Guid.Empty || Probe == Guid.Empty || Revision == 0 || Configuration == 0)
            throw new InvalidDataException("Invalid placement probe identity.");
    }
}
