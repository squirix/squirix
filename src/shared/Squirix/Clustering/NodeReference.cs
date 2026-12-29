using System;

#if SQUIRIX_SERVER
namespace Squirix.Server.Clustering;
#else
namespace Squirix.Clustering;
#endif

/// <summary>Identifies one admitted volume across membership changes.</summary>
public sealed class NodeReference
{
    /// <summary>Gets the member identifier.</summary>
    public required string NodeId { get; init; }

    /// <summary>Gets the expected volume incarnation.</summary>
    public required Guid Incarnation { get; init; }
}
