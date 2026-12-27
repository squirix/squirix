using System;
using Squirix.Server.Cluster.Dynamic;

namespace Squirix.Server.Node.Services;

internal static class GroupCommands
{
    internal static CatalogLogCommand Range(CatalogCheckpoint state, RangeCatalogCommand update) =>
        new(CatalogLogCommand.RangeVersion, state.ClusterId, 0, 0, CatalogOperation.Range, null, null, null, Range: update);

    internal static CatalogLogCommand? Declare(CatalogCheckpoint state, CatalogGroupPlan plan) =>
        RangeGroupAdmission.Allows(state, plan)
            ? new CatalogLogCommand(CatalogLogCommand.RangeVersion, state.ClusterId, 0, 0, CatalogOperation.DeclareGroup, null, null, null, plan)
            : null;

    internal static CatalogLogCommand? Assign(CatalogCheckpoint state, CatalogLearnerPlan plan, ulong revision)
    {
        var edit = new RangeCatalogCommand(RangeCatalogAction.AssignReplica, revision, Learner: plan);
        var allowed = edit.HasShape() && state.Revision == revision && state.Ranges!.Metadata is
        {
            Policy: { ObserveOnly: false, Paused: false, Execution.Replica: true },
            Placement.Pending: null, Budget: { } budget,
        }
        && budget.AllowsLearner(state, plan);
        return allowed ? Range(state, edit) : null;
    }

    internal static CatalogLogCommand? Expand(CatalogCheckpoint state, Guid target) =>
        state.Revision != ulong.MaxValue && RangeExpansion.Begin(state, target, state.Revision + 1) != null
            ? Range(state, new RangeCatalogCommand(RangeCatalogAction.Expand, state.Revision, Group: target))
            : null;

    internal static ClusterCommandResult Evaluate(CatalogCheckpoint state, CatalogLogCommand command)
    {
        var result = command switch
        {
            { Plan: { } group } => Declaration(state, group),
            { Range.Learner: { } learner } => Assignment(state, learner),
            { Range: { Action: RangeCatalogAction.Expand } expansion } => Expansion(state, expansion.Group),
            _ => throw new ArgumentOutOfRangeException(nameof(command)),
        };
        return result ?? Refuse(state, ClusterCommandCode.ChangeRefused);
    }

    internal static ClusterCommandResult? Declaration(CatalogCheckpoint state, CatalogGroupPlan plan)
    {
        if (state.Groups?.FindPlacement(plan.GroupId) is not { } group)
            return ConflictIfUsed(state, plan.OperationId);
        if (!group.Plan.Matches(plan))
            return Refuse(state, ClusterCommandCode.OperationConflict);

        var key = new OperationKey(state.ClusterId, ClusterOperationKind.GroupDeclaration, plan.OperationId, group.DeclaringRevision);
        return new ClusterCommandResult(OperationProjection.Declaration(state, in key, group));
    }

    internal static CatalogLearnerAssignment? FindAssignment(CatalogGroupPlacement group, CatalogLearnerPlan plan)
    {
        if (group.Learner?.Plan == plan)
            return group.Learner;

        foreach (var prior in group.PriorLearners)
        {
            if (prior.Plan == plan)
                return prior;
        }

        return null;
    }

    internal static ClusterCommandResult? Assignment(CatalogCheckpoint state, CatalogLearnerPlan plan)
    {
        if (state.Groups?.FindPlacement(plan.GroupId) is not { } group || FindAssignment(group, plan) is not { } learner)
            return ConflictIfUsed(state, plan.OperationId);

        var key = new OperationKey(state.ClusterId, ClusterOperationKind.ReplicaMove, plan.OperationId, learner.Revision);
        return new ClusterCommandResult(OperationProjection.Assignment(state, in key, learner));
    }

    internal static ClusterCommandResult? Expansion(CatalogCheckpoint state, Guid target)
    {
        if (state.Ranges!.Metadata.Expansion is not { } expansion)
            return null;
        if (expansion.Target != target)
            return Refuse(state, ClusterCommandCode.OperationConflict);

        var key = new OperationKey(state.ClusterId, ClusterOperationKind.Expansion, expansion.Plan, expansion.Accepted);
        return new ClusterCommandResult(OperationProjection.Expansion(state, in key, expansion));
    }

    internal static ClusterCommandResult Refuse(CatalogCheckpoint state, ClusterCommandCode code) => new(code, state.ClusterId, state.Revision);

    private static ClusterCommandResult? ConflictIfUsed(CatalogCheckpoint state, Guid operation) =>
        state.Groups?.HasOperation(operation) == true ? Refuse(state, ClusterCommandCode.OperationConflict) : null;
}
