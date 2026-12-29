using System;

#if SQUIRIX_SERVER
namespace Squirix.Server.Clustering;
#else
namespace Squirix.Clustering;
#endif

/// <summary>Registers the budget of a joined volume exactly once.</summary>
public sealed class EnrollPlacementHostRequest
{
    /// <summary>Gets the expected cluster identifier.</summary>
    public required Guid ClusterId { get; init; }

    /// <summary>Gets the catalog revision on which the edit is based.</summary>
    public required ulong ExpectedCatalogRevision { get; init; }

    /// <summary>Gets the joined node identifier.</summary>
    public required string NodeId { get; init; }

    /// <summary>Gets the admitted volume incarnation.</summary>
    public required Guid Incarnation { get; init; }

    /// <summary>Gets the committed join operation identifier.</summary>
    public required Guid AdmissionId { get; init; }

    /// <summary>Gets the physical host identifier.</summary>
    public required string HostId { get; init; }

    /// <summary>Gets the failure domain shared by correlated hosts.</summary>
    public required string FailureDomain { get; init; }

    /// <summary>Gets the replica limit.</summary>
    public required int MaxReplicas { get; init; }

    /// <summary>Gets the preferred leader limit.</summary>
    public required int MaxPreferredLeaders { get; init; }

    /// <summary>Gets the physical resource capacity.</summary>
    public required ResourceBudget Capacity { get; init; }

    /// <summary>Gets the resources reserved for other workloads.</summary>
    public required ResourceBudget ReservedResources { get; init; }

    /// <summary>Gets the resource demand per replica including possible leadership.</summary>
    public required ResourceBudget ReplicaDemand { get; init; }

    /// <summary>Gets the foreground measurements used for admission.</summary>
    public required ForegroundBudget ForegroundBudget { get; init; }
}
