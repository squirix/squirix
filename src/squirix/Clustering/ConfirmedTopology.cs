using System.Text.Json.Serialization;

namespace Squirix.Clustering;

public sealed partial class ConfirmedTopology
{
    [JsonConstructor]
    internal ConfirmedTopology(ReplicaGroup metadataGroup, Topology source)
    {
        MetadataGroup = metadataGroup;
        Source = source;
    }
}
