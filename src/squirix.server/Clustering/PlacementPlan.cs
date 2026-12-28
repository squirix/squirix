using System;
using Squirix.Server.ClusterRuntime.Dynamic;

namespace Squirix.Server.Clustering;

/// <summary>An accepted placement action awaiting completion.</summary>
public sealed class PlacementPlan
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

    /// <summary>Gets the planner operation identifier.</summary>
    public Guid OperationId { get; }

    /// <summary>Gets the catalog revision that admitted this action.</summary>
    public ulong AcceptedRevision { get; }

    /// <summary>Gets the affected group.</summary>
    public Guid SourceGroupId { get; }

    /// <summary>Gets the affected range, if applicable.</summary>
    public Guid? RangeId { get; }

    /// <summary>Gets the planned change.</summary>
    public PlacementAction Action { get; }

    /// <summary>Gets the originating node for replica and leader changes.</summary>
    public string? SourceNodeId { get; }

    /// <summary>Gets the destination node for replica and leader changes.</summary>
    public string? TargetNodeId { get; }

    /// <summary>Gets the destination group for range changes.</summary>
    public Guid? TargetGroupId { get; }
}
