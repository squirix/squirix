using System;
using System.IO;
using System.Threading;
using Squirix.Networking.Scurry;
using static Squirix.Server.Runtime.Contracts.HandoffFields;

namespace Squirix.Server.Runtime.Contracts;

internal interface IRangeObservationPeer
{
    RangeObservationFrame? Observe(string peer, RangeObservationFrame request, CancellationToken token);
}

internal readonly record struct RangeObservationScope(Guid Cluster, ulong Revision, ulong MapRevision,
    Guid Coordinator, ulong Term, Guid Host, Guid Request);

/// <summary>One read per nonce. Peer names come from the authenticated channel and current membership.</summary>
internal sealed class RangeObservationFrame : WireMessage
{
    internal const int MaximumPayload = (8 * 1024 * 1024) - 128;
    internal static WireParser<RangeObservationFrame> Parser { get; } = new(Read);
    internal required RangeObservationScope Scope { get; init; }
    internal ReadOnlyMemory<byte> Payload { get; init; }

    internal override void Encode(ref WireWriter writer)
    {
        Validate();
        writer.Raw("SQR3"u8);
        writer.Byte(1);
        writer.Byte((byte)'O');
        WriteGuid(ref writer, Scope.Cluster);
        writer.Unsigned(Scope.Revision);
        writer.Unsigned(Scope.MapRevision);
        WriteGuid(ref writer, Scope.Coordinator);
        writer.Unsigned(Scope.Term);
        WriteGuid(ref writer, Scope.Host);
        WriteGuid(ref writer, Scope.Request);
        writer.Bytes(Payload);
    }

    private static RangeObservationFrame Read(ref WireReader reader)
    {
        if (reader.Remaining > MaximumPayload + 128 || !reader.ReadBytes(4, out _).Span.SequenceEqual("SQR3"u8) ||
            reader.Byte() != 1 || reader.Byte() != (byte)'O')
            throw new InvalidDataException("Invalid placement observation envelope.");

        var result = new RangeObservationFrame
        {
            Scope = new(ReadGuid(ref reader), reader.Unsigned(), reader.Unsigned(), ReadGuid(ref reader),
                reader.Unsigned(), ReadGuid(ref reader), ReadGuid(ref reader)),
            Payload = reader.Bytes(out _),
        };
        result.Validate();
        return result;
    }

    private void Validate()
    {
        if (Scope.Cluster == Guid.Empty || Scope.Revision == 0 || Scope.MapRevision == 0 || Scope.Term == 0 ||
            Scope.Coordinator == Guid.Empty || Scope.Host == Guid.Empty || Scope.Request == Guid.Empty ||
            Payload.Length > MaximumPayload)
            throw new InvalidDataException("Missing observation scope or oversized response.");
    }
}
