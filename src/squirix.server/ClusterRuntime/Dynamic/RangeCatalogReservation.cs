using System;
using System.Runtime.InteropServices;

namespace Squirix.Server.ClusterRuntime.Dynamic;

[StructLayout(LayoutKind.Auto)]
internal readonly record struct RangeCatalogReservation(Guid Operation, Guid Source, Guid Target, ulong DebitIndex, long Amount);
