using System.Runtime.InteropServices;

namespace Squirix.Transport.Wire;

[StructLayout(LayoutKind.Auto)]
internal readonly record struct RangeRouteEdge(
    RangeRoute Parent,
    RangeRoute Successor,
    ulong BaseRevision,
    ulong Revision,
    bool IsDirect);
