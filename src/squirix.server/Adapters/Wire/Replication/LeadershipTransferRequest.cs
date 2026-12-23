using System;
using Squirix.Networking.Scurry;

namespace Squirix.Server.Adapters.Wire.Replication;

internal sealed class LeadershipTransferRequest : WireMessage
{
    internal static WireParser<LeadershipTransferRequest> Parser { get; } = new(Read);

    internal required EnvelopeHeader Header { get; init; }

    internal required string Target { get; init; }

    internal ReadOnlyMemory<byte> EffectiveVoting { get; init; }

    internal ReadOnlyMemory<byte>? TransferIntent { get; init; }

    internal override void Encode(ref WireWriter writer)
    {
        Header.Encode(ref writer);
        writer.Text(Target);
        if (!EffectiveVoting.IsEmpty || TransferIntent != null)
            writer.Bytes(EffectiveVoting);
        if (TransferIntent is { } intent)
            writer.Bytes(intent);
    }

    private static LeadershipTransferRequest Read(ref WireReader reader) => new()
    {
        Header = EnvelopeHeader.Read(ref reader),
        Target = reader.Text(),
        EffectiveVoting = reader.Remaining == 0 ? ReadOnlyMemory<byte>.Empty : reader.Bytes(out _),
        TransferIntent = reader.Remaining == 0 ? default(ReadOnlyMemory<byte>?) : reader.Bytes(out _),
    };
}
