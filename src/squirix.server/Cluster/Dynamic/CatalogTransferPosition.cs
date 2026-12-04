using System.Runtime.InteropServices;
using Squirix.Server.Attributes;

namespace Squirix.Server.Cluster.Dynamic;

/// <summary>The exact position of a committed participant record.</summary>
/// <param name="Index">The data group's log index.</param>
/// <param name="Term">The term recorded at that index.</param>
[Immutable]
[StructLayout(LayoutKind.Auto)]
internal readonly record struct CatalogTransferPosition(ulong Index, ulong Term)
{
    internal bool IsValid() => Index > 0 && Term > 0;

    internal bool Follows(in CatalogTransferPosition previous) => Index > previous.Index && Term >= previous.Term;
}
