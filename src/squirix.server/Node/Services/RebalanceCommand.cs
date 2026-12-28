using System;
using Squirix.Server.Cluster.Dynamic;

namespace Squirix.Server.Node.Services;

internal sealed record RebalanceCommand(RebalanceRequest Request) : ICatalogEdit
{
    public Guid ClusterId => Request.ClusterId;

    public ClusterCommandResult? Prepare(CatalogCheckpoint state, out CatalogLogCommand? command)
    {
        command = null;
        var metadata = state.Ranges!.Metadata;
        if (Request.OperationId == Guid.Empty || Request.ExpectedCatalogRevision == 0 || Request.ExpectedPolicyRevision == 0)
            return GroupCommands.Refuse(state, ClusterCommandCode.InvalidRequest);
        if (metadata.Evaluations.IsDefault)
            return GroupCommands.Refuse(state, ClusterCommandCode.CapabilityUnavailable);
        if (Resolve(state) is { } existing)
            return existing;
        if (Request.ExpectedCatalogRevision != state.Revision)
            return GroupCommands.Refuse(state, ClusterCommandCode.RevisionChanged);
        if (Request.ExpectedPolicyRevision != metadata.Policy.Revision)
            return GroupCommands.Refuse(state, ClusterCommandCode.PolicyRevisionChanged);
        if (metadata.PendingEvaluation != null || metadata.Removal != null)
            return GroupCommands.Refuse(state, ClusterCommandCode.PlacementBusy);
        if (metadata.Evaluations.Length >= PlacementEvaluation.Limit)
            return GroupCommands.Refuse(state, ClusterCommandCode.ChangeRefused);

        command = Entry(state, new PlacementEvaluation(Request.OperationId, Guid.NewGuid(), state.Revision, metadata.Policy.Revision));
        return null;
    }

    internal static CatalogLogCommand Entry(CatalogCheckpoint state, PlacementEvaluation evaluation) =>
        new(CatalogLogCommand.RangeVersion, state.ClusterId, 0, 0, CatalogOperation.EvaluatePlacement, null, null, null, Evaluation: evaluation);

    internal static ClusterOperation Project(CatalogCheckpoint state, PlacementEvaluation evaluation)
    {
        var key = new OperationKey(state.ClusterId, ClusterOperationKind.PlacementEvaluation, evaluation.OperationId, evaluation.Accepted);
        var status = evaluation.Result switch
        {
            EvaluationResult.Pending => ClusterOperationStatus.Accepted,
            EvaluationResult.Unknown => ClusterOperationStatus.Unknown,
            EvaluationResult.NoAction or EvaluationResult.Proposed => ClusterOperationStatus.Completed,
            _ => ClusterOperationStatus.Blocked,
        };
        var blocked = status == ClusterOperationStatus.Blocked;
        var stage = Enum.GetName(evaluation.Result)!;
        var plan = evaluation.Plan;
        return new ClusterOperation(in key, state.Revision, status, blocked ? "Blocked" : stage)
        {
            Reason = blocked ? stage : null,
            TerminalRevision = evaluation.Completed == 0 ? null : evaluation.Completed,
            Placement = plan == null ? null : new PlacementPlan(plan, evaluation.Completed),
            PlacementOperationRef = plan == null ? null : new OperationKey(state.ClusterId, ClusterOperationKind.Placement, plan.Id, evaluation.Completed).Encode(),
        };
    }

    internal ClusterCommandResult? Resolve(CatalogCheckpoint state)
    {
        foreach (var item in state.Ranges!.Metadata.Evaluations)
        {
            if (item.OperationId != Request.OperationId)
                continue;

            return item.CatalogRevision == Request.ExpectedCatalogRevision && item.PolicyRevision == Request.ExpectedPolicyRevision
                ? new ClusterCommandResult(Project(state, item))
                : GroupCommands.Refuse(state, ClusterCommandCode.OperationConflict);
        }

        return null;
    }
}
