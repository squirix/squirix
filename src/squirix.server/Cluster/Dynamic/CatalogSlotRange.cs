using System;
using System.Runtime.InteropServices;
using Squirix.Server.Attributes;

namespace Squirix.Server.Cluster.Dynamic;

/// <summary>Describes a contiguous set of slots with the same owner and ownership epoch.</summary>
/// <param name="Start">The first included slot.</param>
/// <param name="End">The first excluded slot.</param>
/// <param name="GroupId">The stable destination group.</param>
/// <param name="Epoch">The epoch shared by the slots in this range.</param>
[Immutable]
[StructLayout(LayoutKind.Auto)]
internal readonly record struct CatalogSlotRange(int Start, int End, Guid GroupId, ulong Epoch);
