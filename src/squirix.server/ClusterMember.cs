using System;

namespace Squirix.Server;

/// <summary>An active admission in the catalog. Membership alone does not establish reachability.</summary>
public sealed class ClusterMember
{
    internal ClusterMember()
    {
    }

    /// <summary>Gets the authenticated member identifier.</summary>
    public string NodeId { get; internal init; } = string.Empty;

    /// <summary>Gets the durable volume identity.</summary>
    public Guid Incarnation { get; internal init; }

    /// <summary>Gets the admission operation identifier, or an empty identifier for a founder.</summary>
    public Guid AdmissionId { get; internal init; }

    /// <summary>Gets a value indicating whether this node has an active removal plan.</summary>
    public bool IsDraining { get; internal init; }
}
