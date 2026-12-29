using System.Text.Json.Serialization;

namespace Squirix.Clustering;

public sealed partial class ChangeEvent
{
    [JsonConstructor]
    internal ChangeEvent(string reportingNodeId)
    {
        ReportingNodeId = reportingNodeId;
    }
}
