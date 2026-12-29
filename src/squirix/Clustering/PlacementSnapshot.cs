using System.Text.Json.Serialization;

namespace Squirix.Clustering;

public sealed partial class PlacementSnapshot
{
    [JsonConstructor]
    internal PlacementSnapshot(PlacementPolicy policy)
    {
        Policy = policy;
    }
}
