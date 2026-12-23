using System;

namespace Squirix.Server.Runtime.Contracts;

[System.Runtime.InteropServices.StructLayout(System.Runtime.InteropServices.LayoutKind.Auto)]
internal readonly record struct RangeObservationScope(
    Guid Cluster,
    ulong Revision,
    ulong MapRevision,
    Guid Coordinator,
    ulong Term,
    Guid Host,
    Guid Request);
