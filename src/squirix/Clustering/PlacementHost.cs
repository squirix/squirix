using System.Text.Json.Serialization;

namespace Squirix.Clustering;

public sealed partial class PlacementHost
{
    [JsonConstructor]
    internal PlacementHost(string nodeId, string failureDomain, string hostId, ResourceBudget capacity, ResourceBudget replicaDemand, ResourceBudget reservedResources)
    {
        NodeId = nodeId;
        FailureDomain = failureDomain;
        HostId = hostId;
        Capacity = capacity;
        ReplicaDemand = replicaDemand;
        ReservedResources = reservedResources;
    }
}
