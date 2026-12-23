using System;

namespace Squirix.Server.Cluster.Dynamic;

[System.Runtime.InteropServices.StructLayout(System.Runtime.InteropServices.LayoutKind.Auto)]
internal readonly record struct RangeCatalogReservation(Guid Operation, Guid Source, Guid Target, ulong DebitIndex, long Amount);
