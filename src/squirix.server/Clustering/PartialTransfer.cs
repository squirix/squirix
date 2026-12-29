using Squirix.Server.ClusterRuntime.Dynamic;

namespace Squirix.Server.Clustering;

public sealed partial class PartialTransfer
{
    internal PartialTransfer(in RangeCatalogOverlay overlay)
    {
        RangeId = overlay.Parent;
        OwnershipEpoch = overlay.Epoch;
        SourceGroupId = overlay.Source;
        TargetGroupId = overlay.Target;
        PlanId = overlay.Plan;
        AttemptId = overlay.Attempt;
        DecisionRevision = overlay.Decision;
    }
}
