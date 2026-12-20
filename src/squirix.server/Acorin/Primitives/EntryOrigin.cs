using System;
using System.Runtime.InteropServices;

namespace Squirix.Server.Acorin.Primitives;

/// <summary>Identifies the replica log that last wrote the physical copy of a key.</summary>
/// <param name="Group">The stable storage group identifier.</param>
/// <param name="Index">The index that wrote or activated the copy.</param>
[StructLayout(LayoutKind.Auto)]
internal readonly record struct EntryOrigin(Guid Group, ulong Index)
{
    internal bool IsKnown => Group != Guid.Empty && Index != 0;
}
