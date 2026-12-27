using System;
using System.Runtime.InteropServices;

namespace Squirix.Transport.Wire;

[StructLayout(LayoutKind.Auto)]
internal readonly record struct RangeRoute(Guid Id, ulong Start, UInt128 End, Guid Owner, ulong Epoch);
