using System.Text.Json.Serialization;

namespace Squirix.Clustering;

public sealed partial class NodeRemovalStatus
{
    [JsonConstructor]
    internal NodeRemovalStatus(string stage, string reason, int remainingGroups, ulong revision)
    {
        RemainingGroups = remainingGroups;
        Revision = revision;
        Reason = reason;
        Stage = stage;
    }
}
