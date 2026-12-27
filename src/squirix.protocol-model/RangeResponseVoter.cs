using System;
using System.Runtime.InteropServices;

namespace Squirix.ProtocolModel;

/// <summary>A physical member and its admitted incarnation.</summary>
/// <param name="Node">Physical member identity.</param>
/// <param name="Incarnation">Admitted incarnation number.</param>
[StructLayout(LayoutKind.Auto)]
internal readonly record struct RangeResponseVoter(Guid Node, ulong Incarnation);
