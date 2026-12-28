using System;
using Squirix.Server.ClusterRuntime.Dynamic;

namespace Squirix.Server.Clustering;

/// <summary>Resource limits for one enrolled host, including founding members.</summary>
public sealed class PlacementHostBudget
{
    internal PlacementHostBudget(RangePlacementBudgetHost host)
    {
        EnrollmentRevision = host.EnrolledAt == 0 ? null : host.EnrolledAt;
        NodeId = host.NodeId;
        Incarnation = host.Incarnation;
        HostId = host.Host;
        FailureDomain = host.Domain;
        IsEligible = host.Eligible;
        MaxReplicas = host.ReplicaLimit;
        MaxPreferredLeaders = host.LeaderLimit;
        Capacity = new ResourceBudget(host.Capacity);
        ReservedResources = new ResourceBudget(host.Reserved);
        ReplicaDemand = new ResourceBudget(host.PerReplica);
        if (host.Foreground is { } foreground)
        {
            ForegroundBudget = new ForegroundBudget
            {
                BaselineP99LatencyTicks = foreground.ControlP99Ticks,
                BaselineRequestsPerSecond = foreground.ControlRequestsPerSecond,
                DiskWriteBytesPerSecond = foreground.DiskBytesPerSecond,
                ReservedDiskWriteBytesPerSecond = foreground.ReservedDiskBytesPerSecond,
            };
        }
    }

    /// <summary>Gets the enrollment index, or null for a founding host.</summary>
    public ulong? EnrollmentRevision { get; }

    /// <summary>Gets the admitted member identifier.</summary>
    public string NodeId { get; }

    /// <summary>Gets the admitted volume identity.</summary>
    public Guid Incarnation { get; }

    /// <summary>Gets the physical host identifier.</summary>
    public string HostId { get; }

    /// <summary>Gets the failure domain shared by correlated hosts.</summary>
    public string FailureDomain { get; }

    /// <summary>Gets a value indicating whether the budget enables placement on this host.</summary>
    public bool IsEligible { get; }

    /// <summary>Gets the replica limit.</summary>
    public int MaxReplicas { get; }

    /// <summary>Gets the preferred leader limit.</summary>
    public int MaxPreferredLeaders { get; }

    /// <summary>Gets the configured physical capacity.</summary>
    public ResourceBudget Capacity { get; }

    /// <summary>Gets the reservation for other workloads.</summary>
    public ResourceBudget ReservedResources { get; }

    /// <summary>Gets the projected demand of one replica.</summary>
    public ResourceBudget ReplicaDemand { get; }

    /// <summary>Gets the optional foreground measurements.</summary>
    public ForegroundBudget? ForegroundBudget { get; }
}
