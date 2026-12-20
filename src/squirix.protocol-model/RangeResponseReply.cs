namespace Squirix.ProtocolModel;

/// <summary>Raw response before the sender classifies it. A write success covers durable replication.</summary>
internal sealed record RangeResponseReply(RangeResponseRound Request, RangeResponseVoter Voter, ulong ResponseTerm, bool Success);
