using System;

namespace Squirix.ProtocolModel;

/// <summary>Normalized keyspace facts captured at durable transitions, independent of production codecs.</summary>
internal readonly record struct GeometrySpan(Guid Id, UInt128 Start, UInt128 End, Guid Owner, ulong Epoch);

internal enum GeometryAction
{
    Split = 1,
    Merge = 2,
    Move = 3,
}

internal sealed record GeometryPlan(
    Guid Attempt,
    GeometryAction Action,
    GeometrySpan Parent,
    GeometrySpan? Neighbor,
    GeometrySpan Successor,
    GeometrySpan? Right,
    ulong SourceConfiguration,
    ulong TargetConfiguration);

internal enum GeometryStep
{
    Create = 1,
    Ready = 2,
    Reserve = 3,
    Fence = 4,
    Seal = 5,
    Decide = 6,
    Activate = 7,
    Publish = 8,
    Release = 9,
    Abort = 10,
    Crash = 11,
    Recover = 12,
    Reconfigure = 13,
    Retire = 14,
    Serve = 15,
    Unfreeze = 16,
    Finish = 17,
    Pause = 18,
    Resume = 19,
}

/// <summary>Events describe observed successes. A rejected event invalidates the trace.</summary>
internal sealed record RangeGeometryEvent(
    long Sequence,
    GeometryStep Step,
    Guid Group,
    ulong Configuration,
    GeometryPlan? Plan = null,
    GeometrySpan? Authority = null,
    ulong Term = 0,
    ulong Applied = 0,
    bool Recoverable = false,
    ulong CatalogTerm = 0,
    ulong CatalogIndex = 0);
