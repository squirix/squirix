using System;
using System.Runtime.InteropServices;
using Squirix.Server.Attributes;

namespace Squirix.Server.Cluster.Dynamic;

/// <summary>A placement proposal with one expected owner and epoch across its range.</summary>
/// <param name="Range">The contiguous proposed slots.</param>
/// <param name="Source">The current serving group.</param>
/// <param name="Target">The destination group.</param>
/// <param name="Epoch">The expected owner epoch.</param>
[Immutable]
[StructLayout(LayoutKind.Auto)]
internal readonly record struct CatalogRangeMove(CatalogTransferRange Range, Guid Source, Guid Target, ulong Epoch);
