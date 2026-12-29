using System.Text.Json.Serialization;

namespace Squirix.Clustering;

public sealed partial class NodeRemovalProgress
{
    [JsonConstructor]
    internal NodeRemovalProgress(string nodeId, NodeRemovalStatus status)
    {
        NodeId = nodeId;
        Status = status;
    }
}
