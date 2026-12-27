namespace Squirix.ProtocolModel;

/// <summary>Raw response before the sender classifies it. A write success covers durable replication.</summary>
/// <param name="Request">Original request.</param>
/// <param name="Voter">Responding member.</param>
/// <param name="ResponseTerm">Term reported by the member.</param>
/// <param name="Success">Whether the request succeeded.</param>
internal sealed record RangeResponseReply(RangeResponseRound Request, RangeResponseVoter Voter, ulong ResponseTerm, bool Success);
