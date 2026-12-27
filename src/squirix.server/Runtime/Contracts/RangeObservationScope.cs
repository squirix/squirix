using System;
using System.Runtime.InteropServices;

namespace Squirix.Server.Runtime.Contracts;

[StructLayout(LayoutKind.Auto)]
internal readonly record struct RangeObservationScope(Guid Cluster, ulong Revision, ulong MapRevision, Guid Coordinator, ulong Term, Guid Host, Guid Request);
