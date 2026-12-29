using System;
using Squirix.Networking.Scurry;

namespace Squirix.Server.Adapters.Wire.Replication;

/// <summary>Contact only. This message cannot deliver a commit index or acknowledge an entry.</summary>
internal sealed class ReplicaHeartbeatRequest : WireMessage
{
    internal static WireParser<ReplicaHeartbeatRequest> Parser { get; } = new(Read);

    internal required ReadOnlyMemory<byte> EffectiveVoting { get; init; }

    internal required EnvelopeHeader Header { get; init; }

    internal override void Encode(ref WireWriter writer)
    {
        Header.Encode(ref writer);
        writer.Bytes(EffectiveVoting);
    }

    private static ReplicaHeartbeatRequest Read(ref WireReader reader) => new()
    {
        Header = EnvelopeHeader.Read(ref reader),
        EffectiveVoting = reader.Bytes(out _),
    };
}
