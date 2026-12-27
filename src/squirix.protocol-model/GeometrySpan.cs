using System;
using System.Runtime.InteropServices;

namespace Squirix.ProtocolModel;

/// <summary>Normalized keyspace facts captured at durable transitions, independent of production codecs.</summary>
/// <param name="Id">Range identity.</param>
/// <param name="Start">Inclusive lower bound.</param>
/// <param name="End">Exclusive upper bound.</param>
/// <param name="Owner">Serving group.</param>
/// <param name="Epoch">Ownership epoch.</param>
[StructLayout(LayoutKind.Auto)]
internal readonly record struct GeometrySpan(Guid Id, UInt128 Start, UInt128 End, Guid Owner, ulong Epoch);
