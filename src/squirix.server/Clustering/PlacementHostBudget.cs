using Squirix.Server.ClusterRuntime.Dynamic;

namespace Squirix.Server.Clustering;

public sealed partial class PlacementHostBudget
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
}
