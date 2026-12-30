using System.Text.Json.Serialization;

namespace Squirix.Clustering;

public sealed partial class NodeBudget
{
    [JsonConstructor]
    internal NodeBudget(string nodeId, string hostId, string failureDomain, ResourceBudget capacity, ResourceBudget reservedResources, ResourceBudget replicaDemand)
    {
        NodeId = nodeId;
        HostId = hostId;
        FailureDomain = failureDomain;
        Capacity = capacity;
        ReservedResources = reservedResources;
        ReplicaDemand = replicaDemand;
    }
}
