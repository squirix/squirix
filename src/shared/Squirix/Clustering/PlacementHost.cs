using System;
using System.Text.Json.Serialization;

#if SQUIRIX_SERVER
namespace Squirix.Server.Clustering;
#else
namespace Squirix.Clustering;
#endif

/// <summary>A detached host configuration. Only joined nodes can be enrolled. Fill the declared limits and measured rates before submitting. Do not edit concurrently.</summary>
public sealed partial class PlacementHost
{
    /// <summary>Gets the committed join operation identifier, or null for a founder.</summary>
    [JsonInclude]
    public Guid? AdmissionId { get; internal init; }

    /// <summary>Gets or sets the sustainable host envelope to inspect or fill.</summary>
    public ResourceBudget Capacity { get; set; }

    /// <summary>Gets the exact catalog revision for this edit.</summary>
    [JsonInclude]
    public ulong CatalogRevision { get; internal init; }

    /// <summary>Gets the catalog cluster identifier.</summary>
    [JsonInclude]
    public Guid ClusterId { get; internal init; }

    /// <summary>Gets or sets the measured foreground p99 latency at equal offered load in 100 ns ticks.</summary>
    public long BaselineP99LatencyTicks { get; set; }

    /// <summary>Gets or sets the measured foreground throughput at equal offered load in requests per second.</summary>
    public long BaselineRequestsPerSecond { get; set; }

    /// <summary>Gets or sets the sustainable disk write rate in bytes per second.</summary>
    public long DiskWriteBytesPerSecond { get; set; }

    /// <summary>Gets or sets the failure domain shared by correlated hosts.</summary>
    public string FailureDomain { get; set; }

    /// <summary>Gets a value indicating whether the catalog already assigns this host a budget.</summary>
    public bool IsEnrolled => Budget != null;

    /// <summary>Gets the recorded budget, or null before enrollment.</summary>
    [JsonInclude]
    public PlacementHostBudget? Budget { get; internal init; }

    /// <summary>Gets or sets the unique physical host identifier.</summary>
    public string HostId { get; set; }

    /// <summary>Gets the admitted disk incarnation.</summary>
    [JsonInclude]
    public Guid Incarnation { get; internal init; }

    /// <summary>Gets or sets the planned leadership limit, from 1 to 32 and at most the replica limit.</summary>
    public int MaxPreferredLeaders { get; set; }

    /// <summary>Gets the authenticated node identifier.</summary>
    [JsonInclude]
    public string NodeId { get; internal init; }

    /// <summary>Gets or sets the per-replica demand including promotion and recovery.</summary>
    public ResourceBudget ReplicaDemand { get; set; }

    /// <summary>Gets or sets the maximum hosted data groups, from 1 to 64.</summary>
    public int MaxReplicas { get; set; }

    /// <summary>Gets or sets the resources reserved for other work.</summary>
    public ResourceBudget ReservedResources { get; set; }

    /// <summary>Gets or sets the disk write rate reserved for other work in bytes per second.</summary>
    public long ReservedDiskWriteBytesPerSecond { get; set; }

    internal EnrollPlacementHostRequest ToRequest() => new()
    {
        ClusterId = ClusterId,
        ExpectedCatalogRevision = CatalogRevision,
        NodeId = NodeId,
        Incarnation = Incarnation,
        AdmissionId = AdmissionId.GetValueOrDefault(),
        HostId = HostId,
        FailureDomain = FailureDomain,
        MaxReplicas = MaxReplicas,
        MaxPreferredLeaders = MaxPreferredLeaders,
        Capacity = Capacity,
        ReplicaDemand = ReplicaDemand,
        ReservedResources = ReservedResources,
        ForegroundBudget = new ForegroundBudget
        {
            BaselineP99LatencyTicks = BaselineP99LatencyTicks,
            BaselineRequestsPerSecond = BaselineRequestsPerSecond,
            DiskWriteBytesPerSecond = DiskWriteBytesPerSecond,
            ReservedDiskWriteBytesPerSecond = ReservedDiskWriteBytesPerSecond,
        },
    };
}
