using Squirix.Server.ClusterRuntime.Dynamic;

namespace Squirix.Server.Clustering;

public sealed partial class NodeRemovalStatus
{
    internal NodeRemovalStatus(string stage, string reason, int remainingGroups, ulong revision)
    {
        Stage = stage;
        Reason = reason;
        RemainingGroups = remainingGroups;
        Revision = revision;
    }

    internal static NodeRemovalStatus Refused(CatalogRemovalRequest.Refusal result, ulong revision)
    {
        var retry = result is CatalogRemovalRequest.Refusal.RevisionChanged or CatalogRemovalRequest.Refusal.CatalogNotReady;
        return new NodeRemovalStatus(retry ? "Waiting" : "Refused", System.Enum.GetName(result) ?? "Unknown", 0, revision);
    }
}
