using Squirix.Server.ClusterRuntime.Dynamic;

namespace Squirix.Server.Clustering;

public sealed partial class Expansion
{
    internal Expansion(RangeExpansion expansion, RangeCatalogMetadata metadata)
    {
        OperationId = expansion.Plan;
        TargetGroupId = expansion.Target;
        AcceptedRevision = expansion.Accepted;
        CompletedRevision = expansion.Completed == 0 ? null : expansion.Completed;
        IsBlocked = expansion.ExportFailures(metadata) >= 2;
    }
}
