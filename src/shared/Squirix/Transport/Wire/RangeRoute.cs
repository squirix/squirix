using System;

namespace Squirix.Transport.Wire;

internal readonly record struct RangeRoute(Guid Id, ulong Start, UInt128 End, Guid Owner, ulong Epoch);

internal readonly record struct RangeRouteEdge(
    RangeRoute Parent,
    RangeRoute Successor,
    ulong BaseRevision,
    ulong Revision,
    bool IsDirect);
