using Squirix.Server.Runtime.Contracts;

namespace Squirix.Server.ClusterRuntime.Dynamic;

internal sealed record RangeDecision(
    RangeChange Change,
    ulong Reservation,
    HandoffLogPosition? Barrier = null,
    HandoffLogPosition? Ready = null,
    string? Digest = null,
    ulong Decision = 0,
    bool Aborted = false,
    HandoffLogPosition? Applied = null,
    ulong Published = 0,
    HandoffLogPosition? Cleanup = null,
    ulong Released = 0,
    ulong DecisionTerm = 0,
    ulong PublicationTerm = 0);
