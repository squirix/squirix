using System;
using Squirix.Server.Clustering;
using Squirix.Server.ClusterRuntime.Dynamic;

namespace Squirix.Server.Node.Services;

internal sealed record RebalanceCommand(RebalanceRequest Request) : ICatalogEdit
{
    public Guid ClusterId => Request.ClusterId;

    public CommandResult? Prepare(CatalogCheckpoint state, out CatalogLogCommand? command)
    {
        command = null;
        var metadata = state.Ranges!.Metadata;
        if (Request.OperationId == Guid.Empty || Request.ExpectedCatalogRevision == 0 || Request.ExpectedPolicyRevision == 0)
            return GroupCommands.Refuse(state, CommandCode.InvalidRequest);
        if (metadata.Evaluations.IsDefault)
            return GroupCommands.Refuse(state, CommandCode.CapabilityUnavailable);
        if (Resolve(state) is { } existing)
            return existing;
        if (Request.ExpectedCatalogRevision != state.Revision)
            return GroupCommands.Refuse(state, CommandCode.RevisionChanged);
        if (Request.ExpectedPolicyRevision != metadata.Policy.Revision)
            return GroupCommands.Refuse(state, CommandCode.PolicyRevisionChanged);
        if (metadata.PendingEvaluation != null || metadata.Removal != null)
            return GroupCommands.Refuse(state, CommandCode.PlacementBusy);
        if (metadata.Evaluations.Length >= PlacementEvaluation.Limit)
            return GroupCommands.Refuse(state, CommandCode.ChangeRefused);

        command = Entry(state, new PlacementEvaluation(Request.OperationId, Guid.NewGuid(), state.Revision, metadata.Policy.Revision));
        return null;
    }

    internal static CatalogLogCommand Entry(CatalogCheckpoint state, PlacementEvaluation evaluation) =>
        new(CatalogLogCommand.RangeVersion, state.ClusterId, 0, 0, CatalogOperation.EvaluatePlacement, null, null, null, Evaluation: evaluation);

    internal static Operation Project(CatalogCheckpoint state, PlacementEvaluation evaluation)
    {
        var key = new OperationKey(state.ClusterId, OperationKind.PlacementEvaluation, evaluation.OperationId, evaluation.Accepted);
        var status = evaluation.Result switch
        {
            EvaluationResult.Pending => OperationState.Accepted,
            EvaluationResult.Unknown => OperationState.Unknown,
            EvaluationResult.NoAction or EvaluationResult.Proposed => OperationState.Completed,
            _ => OperationState.Blocked,
        };
        var blocked = status == OperationState.Blocked;
        var stage = Enum.GetName(evaluation.Result)!;
        var plan = evaluation.Plan;
        return new Operation(in key, state.Revision, status, blocked ? "Blocked" : stage)
        {
            Reason = blocked ? stage : null,
            TerminalRevision = evaluation.Completed == 0 ? null : evaluation.Completed,
            Placement = plan == null ? null : new PlacementPlan(plan, evaluation.Completed),
            PlacementOperationRef = plan == null ? null : new OperationKey(state.ClusterId, OperationKind.Placement, plan.Id, evaluation.Completed).Encode(),
        };
    }

    internal CommandResult? Resolve(CatalogCheckpoint state)
    {
        foreach (var item in state.Ranges!.Metadata.Evaluations)
        {
            if (item.OperationId != Request.OperationId)
                continue;

            return item.CatalogRevision == Request.ExpectedCatalogRevision && item.PolicyRevision == Request.ExpectedPolicyRevision
                ? new CommandResult(Project(state, item))
                : GroupCommands.Refuse(state, CommandCode.OperationConflict);
        }

        return null;
    }
}
