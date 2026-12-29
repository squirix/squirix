using System.Text.Json.Serialization;

namespace Squirix.Clustering;

public sealed partial class PlacementPolicy
{
    [JsonConstructor]
    internal PlacementPolicy(string observation)
    {
        Observation = observation;
    }
}
