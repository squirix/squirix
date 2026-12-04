using System;
using System.IO;
using Squirix.Server.Runtime.Contracts;
using Squirix.Transport.Wire.Codec;
using static Squirix.Server.Runtime.Contracts.HandoffFields;

namespace Squirix.Server.Cluster.Transport;

/// <summary>The observed participant log position, optional sealed prefix or one bounded source chunk.</summary>
internal sealed class HandoffPeerReceipt : WireMessage
{
    internal static WireParser<HandoffPeerReceipt> Parser { get; } = new(Read);

    internal HandoffLogPosition? Position { get; init; }

    internal HandoffLogPosition? Freeze { get; init; }

    internal HandoffLogPosition? Ready { get; init; }

    internal int Chunks { get; init; }

    internal string? Digest { get; init; }

    internal ReadOnlyMemory<byte> Bytes { get; init; }

    internal HandoffBoundary? Boundary { get; init; }

    internal override void Encode(ref WireWriter writer)
    {
        WriteOptionalPosition(ref writer, Position);
        WriteOptionalPosition(ref writer, Freeze);
        WriteOptionalPosition(ref writer, Ready);
        writer.Unsigned(ulong.CreateChecked(Chunks));
        writer.Text(Digest ?? string.Empty);
        writer.Bytes(Bytes);
        WriteBoundary(ref writer, Boundary);
    }

    private static HandoffPeerReceipt Read(ref WireReader reader)
    {
        var response = new HandoffPeerReceipt
        {
            Position = ReadOptionalPosition(ref reader),
            Freeze = ReadOptionalPosition(ref reader),
            Ready = ReadOptionalPosition(ref reader),
            Chunks = int.CreateChecked(reader.Unsigned()),
            Digest = reader.Text(),
            Bytes = reader.Bytes(out _),
            Boundary = ReadBoundary(ref reader),
        };
        var invalidDigest = response.Digest is { Length: not 0 } digest && (digest.Length != 64 || !HandoffBoundary.IsHex(digest));
        var valid = response.Position?.IsValid() != false && response.Freeze?.IsValid() != false && response.Ready?.IsValid() != false &&
                    response.Bytes.Length <= HandoffPeerRequest.Limit && !invalidDigest && response.Boundary?.IsValid() != false;
        return valid ? response : throw new InvalidDataException("Invalid handoff participant receipt.");
    }
}
