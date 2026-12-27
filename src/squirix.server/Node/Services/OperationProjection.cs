using System;
using System.Threading;
using Squirix.Server.Cluster.Dynamic;

namespace Squirix.Server.Node.Services;

internal static class OperationProjection
{
    internal static ClusterOperation Declaration(CatalogCheckpoint state, in OperationKey key, CatalogGroupPlacement group)
    {
        var ready = group.Proof != null;
        var status = ready ? ClusterOperationStatus.Completed : ClusterOperationStatus.Accepted;
        return new ClusterOperation(in key, state.Revision, status, ready ? "Ready" : "Declared")
        {
            GroupId = group.Plan.GroupId,
            PreferredLeaderId = group.Plan.PreferredLeader,
            VoterIds = [.. group.Plan.Voters.AsSpan()],
            TerminalRevision = ready ? group.ReadyRevision : null,
            IsDraining = RangeGroupLifecycle.IsDraining(state, group.Plan.GroupId),
            IsRetired = RangeGroupLifecycle.IsRetired(state, group.Plan.GroupId),
        };
    }

    internal static ClusterOperation Assignment(CatalogCheckpoint state, in OperationKey key, CatalogLearnerAssignment learner)
    {
        var plan = learner.Plan;
        var admission = state.Membership!.HistoricalAdmission(plan.CandidateNodeId);
        var stage = learner switch
        {
            { Promotion: not null } => "Promoted",
            { Proof: not null } => "FinalVoterConfiguration",
            _ => "LearnerCatchUp",
        };
        var status = learner.Promotion == null ? ClusterOperationStatus.Accepted : ClusterOperationStatus.Completed;
        return new ClusterOperation(in key, state.Revision, status, stage)
        {
            GroupId = key.Kind == ClusterOperationKind.MetadataReplacement ? null : plan.GroupId,
            NodeId = plan.CandidateNodeId,
            Incarnation = admission?.Node.Incarnation,
            AdmissionId = admission?.OperationId == Guid.Empty ? null : admission?.OperationId,
            ReplacedNodeId = plan.ReplacedNodeId,
            ReplacedIncarnation = state.Membership.HistoricalAdmission(plan.ReplacedNodeId)?.Node.Incarnation,
            TerminalRevision = learner.Promotion == null ? null : learner.PromotionRevision,
        };
    }

    internal static ClusterOperation Removal(CatalogCheckpoint state, in OperationKey key, CatalogRemoval removal, ulong? retired, out SquirixNodeRemovalStatus progress)
    {
        progress = retired == null ? removal.Progress(state) : new SquirixNodeRemovalStatus("Removed", string.Empty, 0, retired.Value);
        var status = retired == null ? ClusterOperationStatus.Accepted : ClusterOperationStatus.Completed;
        return new ClusterOperation(in key, state.Revision, status, progress.Stage)
        {
            NodeId = removal.Request.NodeId,
            Incarnation = removal.Request.Incarnation,
            RemainingGroups = progress.RemainingGroups,
            Reason = retired == null ? progress.Reason : null,
            TerminalRevision = retired,
        };
    }

    internal static ClusterOperation Expansion(CatalogCheckpoint state, in OperationKey key, RangeExpansion expansion)
    {
        var metadata = state.Ranges!.Metadata;
        var reason = expansion.ExportFailures(metadata) >= 2 ? "ExportFailures" : null;
        var status = reason == null ? ClusterOperationStatus.Accepted : ClusterOperationStatus.Blocked;
        if (expansion.Completed != 0)
            status = ClusterOperationStatus.Completed;

        return new ClusterOperation(in key, state.Revision, status, expansion.Completed == 0 ? "Expanding" : "Completed")
        {
            TargetGroupId = expansion.Target,
            Reason = reason,
            TerminalRevision = expansion.Completed == 0 ? null : expansion.Completed,
        };
    }

    internal static ClusterOperation Change(CatalogCheckpoint state, in OperationKey key, RangeDecision decision, CancellationToken token)
    {
        var transition = new RangeTransition(decision, token);
        var status = decision.Released == 0 ? ClusterOperationStatus.Accepted : ClusterOperationStatus.Completed;
        if (decision.Aborted)
            status = ClusterOperationStatus.Rejected;

        var stage = decision.Released == 0 ? Enum.GetName(transition.Stage)! : "Released";
        return new ClusterOperation(in key, state.Revision, status, stage)
        {
            RangeChange = transition,
            Reason = decision.Aborted ? "Aborted" : null,
            TerminalRevision = decision.Released == 0 ? null : decision.Released,
        };
    }

    internal static ClusterOperation Placement(CatalogCheckpoint state, in OperationKey key, RangePlacementIntent plan, ulong? terminal)
    {
        var queue = state.Ranges!.Metadata.Placement;
        var election = terminal == null ? null : queue.Leadership;
        var status = terminal == null ? ClusterOperationStatus.Accepted : ClosedStatus(state.Ranges.Metadata, plan, key.Accepted);
        var stage = terminal == null ? "Pending" : "Closed";
        if (election != null)
            stage = Enum.GetName(election.Result)!;
        else if (terminal != null && plan.Kind == RangePlacementKind.Replica && queue.Promotion == null)
            stage = "Withdrawn";

        var action = new PlacementPlan(plan, key.Accepted);
        return new ClusterOperation(in key, state.Revision, status, stage)
        {
            GroupId = plan.Group,
            TargetGroupId = action.TargetGroupId,
            Placement = action,
            WinnerNodeId = election?.Winner,
            ElectionTerm = election?.Term,
            TerminalRevision = terminal,
        };
    }

    private static ClusterOperationStatus ClosedStatus(RangeCatalogMetadata metadata, RangePlacementIntent plan, ulong accepted)
    {
        if (plan.Kind == RangePlacementKind.Leader)
            return metadata.Placement.Leadership?.Result == RangeLeadershipResult.Elected ? ClusterOperationStatus.Completed : ClusterOperationStatus.Unknown;
        if (plan.Kind == RangePlacementKind.Replica)
            return metadata.Placement.Promotion == null ? ClusterOperationStatus.Unknown : ClusterOperationStatus.Completed;

        // A planner can close an intent without executing it, or after only the split.
        for (var index = metadata.Decisions.Length - 1; index >= 0; index--)
        {
            var decision = metadata.Decisions[index];
            if (decision.Change.Plan != plan.Id || decision.Reservation <= accepted || decision.Released > metadata.Placement.CompletedAt)
                continue;

            var final = plan.Kind == RangePlacementKind.Merge || (decision.Change.IsTransfer && decision.Change.Through == null);
            return final && decision is { Aborted: false, Published: > 0, Released: > 0 } ? ClusterOperationStatus.Completed : ClusterOperationStatus.Unknown;
        }

        return ClusterOperationStatus.Unknown;
    }
}
