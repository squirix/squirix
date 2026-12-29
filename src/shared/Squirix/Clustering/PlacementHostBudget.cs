using System;
using System.Text.Json.Serialization;

#if SQUIRIX_SERVER
namespace Squirix.Server.Clustering;
#else
namespace Squirix.Clustering;
#endif

/// <summary>Resource limits for one enrolled host, including founding members.</summary>
public sealed partial class PlacementHostBudget
{
    /// <summary>Gets the enrollment index, or null for a founding host.</summary>
    [JsonInclude]
    public ulong? EnrollmentRevision { get; internal init; }

    /// <summary>Gets the admitted member identifier.</summary>
    [JsonInclude]
    public string NodeId { get; internal init; }

    /// <summary>Gets the admitted volume identity.</summary>
    [JsonInclude]
    public Guid Incarnation { get; internal init; }

    /// <summary>Gets the physical host identifier.</summary>
    [JsonInclude]
    public string HostId { get; internal init; }

    /// <summary>Gets the failure domain shared by correlated hosts.</summary>
    [JsonInclude]
    public string FailureDomain { get; internal init; }

    /// <summary>Gets a value indicating whether the budget enables placement on this host.</summary>
    [JsonInclude]
    public bool IsEligible { get; internal init; }

    /// <summary>Gets the replica limit.</summary>
    [JsonInclude]
    public int MaxReplicas { get; internal init; }

    /// <summary>Gets the preferred leader limit.</summary>
    [JsonInclude]
    public int MaxPreferredLeaders { get; internal init; }

    /// <summary>Gets the configured physical capacity.</summary>
    [JsonInclude]
    public ResourceBudget Capacity { get; internal init; }

    /// <summary>Gets the reservation for other workloads.</summary>
    [JsonInclude]
    public ResourceBudget ReservedResources { get; internal init; }

    /// <summary>Gets the projected demand of one replica.</summary>
    [JsonInclude]
    public ResourceBudget ReplicaDemand { get; internal init; }

    /// <summary>Gets the optional foreground measurements.</summary>
    [JsonInclude]
    public ForegroundBudget? ForegroundBudget { get; internal init; }
}
