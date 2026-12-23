using System;

namespace Squirix.ProtocolModel;

/// <summary>One observed proposal or ReadIndex probe, including its exact item and requested effect.</summary>
/// <param name="Group">Serving group.</param>
/// <param name="Term">Leader term.</param>
/// <param name="Configuration">Membership revision.</param>
/// <param name="Sequence">Monotonic trace position.</param>
/// <param name="Index">Log index or read barrier.</param>
/// <param name="Ordinal">Position within the log entry.</param>
/// <param name="Epoch">Range ownership epoch.</param>
/// <param name="Cache">Cache name.</param>
/// <param name="Key">Register key.</param>
/// <param name="Operation">Logical operation identity.</param>
/// <param name="Value">Proposed value, or null for deletion or a read.</param>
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
