using Squirix.Networking.Scurry;

namespace Squirix.Server.Adapters.Wire.Replication;

/// <summary>The renewed term, a higher observed term, or zero when contact was refused.</summary>
internal sealed class ReplicaHeartbeatReply : WireMessage
{
    internal static WireParser<ReplicaHeartbeatReply> Parser { get; } = new(Read);

    internal required ulong Term { get; init; }

    internal override void Encode(ref WireWriter writer) => writer.Unsigned(Term);

    private static ReplicaHeartbeatReply Read(ref WireReader reader) => new() { Term = reader.Unsigned() };
}
