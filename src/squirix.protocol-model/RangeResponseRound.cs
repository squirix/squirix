using System;

namespace Squirix.ProtocolModel;

/// <summary>One observed proposal or ReadIndex probe, including its exact item and requested effect.</summary>
internal sealed record RangeResponseRound(
    Guid Group,
    ulong Term,
    ulong Configuration,
    ulong Sequence,
    ulong Index,
    int Ordinal,
    ulong Epoch,
    string Cache,
    string Key,
    string Operation,
    string? Value);
