using System;

namespace Squirix.Server.Clustering;

/// <summary>Identifies one admitted volume across membership changes.</summary>
public sealed class NodeReference
{
    /// <summary>Gets the member identifier.</summary>
    public required string NodeId { get; init; }

    /// <summary>Gets the expected volume incarnation.</summary>
    public required Guid Incarnation { get; init; }
}
