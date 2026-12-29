using System;

namespace Squirix.Server.Clustering;

/// <summary>Identity, advertised origins and placement budget of one founding data member.</summary>
public sealed class GenesisMember
{
    /// <summary>Gets the physical capacity.</summary>
    public required ResourceBudget Capacity { get; init; }

    /// <summary>Gets the failure domain.</summary>
    public required string FailureDomain { get; init; }

    /// <summary>Gets the optional disk and foreground control budget.</summary>
    public ForegroundBudget? ForegroundBudget { get; init; }

    /// <summary>Gets the physical host identifier.</summary>
    public required string HostId { get; init; }

    /// <summary>Gets the persistent identifier of this data volume.</summary>
    public required Guid Incarnation { get; init; }

    /// <summary>Gets a value indicating whether this member votes in the initial RF3 or RF4 metadata group. All founding members vote in new RF5 clusters.</summary>
    public required bool IsMetadataVoter { get; init; }

    /// <summary>Gets the preferred leader limit, from 1 to 32 and no greater than the replica limit.</summary>
    public required int MaxPreferredLeaders { get; init; }

    /// <summary>Gets the HTTPS native origin.</summary>
    public required Uri NativeAddress { get; init; }

    /// <summary>Gets the peer-authenticated node identifier.</summary>
    public required string NodeId { get; init; }

    /// <summary>Gets the HTTPS peer origin.</summary>
    public required Uri PeerAddress { get; init; }

    /// <summary>Gets the resource demand per replica including possible leadership.</summary>
    public required ResourceBudget ReplicaDemand { get; init; }

    /// <summary>Gets the replica limit for this host, from 1 to 64.</summary>
    public required int MaxReplicas { get; init; }

    /// <summary>Gets the resources reserved for other workloads, or null for zero.</summary>
    public ResourceBudget? ReservedResources { get; init; }

    /// <summary>Gets the secure RESP origin.</summary>
    public required Uri RespAddress { get; init; }
}
