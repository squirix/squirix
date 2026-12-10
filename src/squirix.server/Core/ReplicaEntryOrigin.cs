using System;
using System.Runtime.InteropServices;
using Squirix.Server.Attributes;

namespace Squirix.Server.Core;

/// <summary>Identifies the replica log that last wrote the physical copy of a key.</summary>
/// <param name="Group">The stable storage group identifier.</param>
/// <param name="Index">The index that wrote or activated the copy.</param>
[Immutable]
[StructLayout(LayoutKind.Auto)]
internal readonly record struct ReplicaEntryOrigin(Guid Group, ulong Index)
{
    internal bool IsKnown => Group != Guid.Empty && Index != 0;
}
