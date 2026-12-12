using System;
using System.Runtime.InteropServices;
using Squirix.Server.Attributes;

namespace Squirix.Server.Cluster.Dynamic;

/// <summary>A placement move conditional on the slot owner and epoch used to plan it.</summary>
/// <param name="Slot">The slot to place.</param>
/// <param name="Source">The currently committed group.</param>
/// <param name="Epoch">The current ownership epoch.</param>
/// <param name="Target">The intended new group.</param>
[Immutable]
[StructLayout(LayoutKind.Auto)]
internal readonly record struct CatalogSlotMove(int Slot, Guid Source, ulong Epoch, Guid Target);
