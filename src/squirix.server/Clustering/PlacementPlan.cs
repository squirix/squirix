using System;
using Squirix.Server.ClusterRuntime.Dynamic;

namespace Squirix.Server.Clustering;

public sealed partial class PlacementPlan
{
    internal PlacementPlan(RangePlacementIntent plan, ulong acceptedRevision)
    {
        OperationId = plan.Id;
        AcceptedRevision = acceptedRevision;
        SourceGroupId = plan.Group;
        RangeId = plan.Range == Guid.Empty ? null : plan.Range;
        Action = plan.Kind switch
        {
            RangePlacementKind.Leader => PlacementAction.LeaderTransfer,
            RangePlacementKind.Replica => PlacementAction.ReplicaMove,
            RangePlacementKind.Transfer => PlacementAction.RangeTransfer,
            RangePlacementKind.SplitAndMove => PlacementAction.SplitAndMove,
            RangePlacementKind.Merge => PlacementAction.Merge,
            RangePlacementKind.Colocate => PlacementAction.Colocate,
            _ => throw new ArgumentOutOfRangeException(nameof(plan)),
        };
        if (plan.Kind is RangePlacementKind.Leader or RangePlacementKind.Replica)
        {
            SourceNodeId = plan.SourceNode;
            TargetNodeId = plan.Target;
        }
        else
        {
            TargetGroupId = plan.Kind == RangePlacementKind.Merge ? plan.Group : Guid.ParseExact(plan.Target, "N");
        }
    }
}
