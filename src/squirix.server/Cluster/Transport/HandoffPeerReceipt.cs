using System;
using System.IO;
using Squirix.Networking.Scurry;
using Squirix.Server.Runtime.Contracts;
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

    internal bool IsPrecopy { get; init; }

    internal bool CanReusePrecopy { get; init; }

    internal override void Encode(ref WireWriter writer)
    {
        WriteOptionalPosition(ref writer, Position);
        WriteOptionalPosition(ref writer, Freeze);
        WriteOptionalPosition(ref writer, Ready);
        writer.Unsigned(ulong.CreateChecked(Chunks));
        writer.Text(Digest ?? string.Empty);
        writer.Bytes(Bytes);
        WriteBoundary(ref writer, Boundary);
        if (IsPrecopy || CanReusePrecopy)
            writer.Byte(byte.CreateChecked((IsPrecopy ? 1 : 0) | (CanReusePrecopy ? 2 : 0)));
    }

    private static HandoffPeerReceipt Read(ref WireReader reader)
    {
        var position = ReadOptionalPosition(ref reader);
        var freeze = ReadOptionalPosition(ref reader);
        var ready = ReadOptionalPosition(ref reader);
        var chunks = int.CreateChecked(reader.Unsigned());
        var digestText = reader.Text();
        var bytes = reader.Bytes(out _);
        var boundary = ReadBoundary(ref reader);
        var flags = reader.Remaining == 0 ? byte.MinValue : reader.Byte();
        var response = new HandoffPeerReceipt
        {
            Position = position,
            Freeze = freeze,
            Ready = ready,
            Chunks = chunks,
            Digest = digestText,
            Bytes = bytes,
            Boundary = boundary,
            IsPrecopy = (flags & 1) != 0,
            CanReusePrecopy = (flags & 2) != 0,
        };
        if (flags > 2 || reader.Remaining != 0)
            throw new InvalidDataException("Invalid pre-copy receipt flags.");
        var invalidDigest = response.Digest is { Length: not 0 } digest && (digest.Length != 64 || !HandoffBoundary.IsHex(digest));
        var valid = response.Position?.IsValid() != false && response.Freeze?.IsValid() != false && response.Ready?.IsValid() != false &&
                    response.Bytes.Length <= HandoffPeerRequest.Limit && !invalidDigest && response.Boundary?.IsValid() != false;
        return valid ? response : throw new InvalidDataException("Invalid handoff participant receipt.");
    }
}
