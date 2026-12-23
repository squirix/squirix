using System;

namespace Squirix.ProtocolModel;

internal sealed record RangeTraceFrame<T>(
    int Version,
    Guid Cluster,
    Guid Run,
    string Revision,
    int Position,
    Guid Attempt,
    string KeyDigest,
    string? WitnessedFault,
    T Event);
