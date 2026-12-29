using System.Text.Json.Serialization;

namespace Squirix.Clustering;

public sealed partial class Snapshot
{
    [JsonConstructor]
    internal Snapshot(string eventCursor, Topology topology)
    {
        EventCursor = eventCursor;
        Topology = topology;
    }
}
