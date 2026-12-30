using System;
using Squirix.Server.Clustering;
using Squirix.Server.ClusterRuntime.Dynamic;

namespace Squirix.Server.Node.Services;

/// <summary>Reports only facts with a committed index newer than the last local sample.</summary>
internal static class ClusterCatalogEvents
{
    internal static void Publish(ClusterEventLog log, ulong previous, CatalogCheckpoint state)
    {
        if (state.Revision <= previous)
            return;

        log.Publish(new ClusterObservation(EventKind.CatalogChanged, state.Revision));
        if (state.Membership is { } membership && membership.Revision > previous)
            PublishMembers(log, previous, membership);
        if (state.MetadataVoting is { } voting && voting.Index > previous)
            log.Publish(new ClusterObservation(EventKind.VotersChanged, voting.Index, Term: voting.Term));

        foreach (var assignment in state.MetadataLearners)
            PublishLearner(log, previous, null, assignment);

        if (state.Groups is { } groups)
        {
            foreach (var group in groups.Placements)
                PublishGroup(log, previous, group);
        }

        if (state.Ranges is { } ranges)
            PublishRanges(log, previous, ranges.Metadata);
    }

    private static string? Reference(ClusterEventLog log, OperationKind kind, Guid? id, ulong accepted) =>
        id is { } operation && operation != Guid.Empty && accepted > 0 ? new OperationKey(log.ClusterId, kind, operation, accepted).Encode() : null;

    private static void PublishMembers(ClusterEventLog log, ulong previous, CatalogMembership membership)
    {
        foreach (var member in membership.Admissions)
        {
            if (member.Revision > previous)
                log.Publish(new ClusterObservation(EventKind.MemberAdmitted, member.Revision, NodeId: member.Node.NodeId, OperationId: member.OperationId));
        }

        foreach (var retired in membership.Retirements)
        {
            if (retired.Revision > previous)
            {
                var request = retired.Removal.Request;
                log.Publish(new ClusterObservation(
                    EventKind.MemberRetired,
                    retired.Revision,
                    NodeId: request.NodeId,
                    OperationId: request.OperationId,
                    OperationRef: Reference(log, OperationKind.NodeRemoval, request.OperationId, retired.Removal.Revision)));
            }
        }
    }

    private static void PublishGroup(ClusterEventLog log, ulong previous, CatalogGroupPlacement group)
    {
        var id = group.Plan.GroupId;
        if (group.DeclaringRevision > previous)
        {
            log.Publish(new ClusterObservation(
                EventKind.GroupDeclared,
                group.DeclaringRevision,
                id,
                OperationId: group.Plan.OperationId,
                OperationRef: Reference(log, OperationKind.GroupDeclaration, group.Plan.OperationId, group.DeclaringRevision)));
        }

        if (group.ReadyRevision > previous)
        {
            log.Publish(new ClusterObservation(
                EventKind.GroupReady,
                group.ReadyRevision,
                id,
                OperationId: group.Plan.OperationId,
                OperationRef: Reference(log, OperationKind.GroupDeclaration, group.Plan.OperationId, group.DeclaringRevision)));
        }

        foreach (var assignment in group.PriorLearners)
            PublishLearner(log, previous, id, assignment);

        if (group.Learner != null)
            PublishLearner(log, previous, id, group.Learner);
    }

    private static void PublishLearner(ClusterEventLog log, ulong previous, Guid? id, CatalogLearnerAssignment learner)
    {
        var node = learner.Plan.CandidateNodeId;
        var operation = learner.Plan.OperationId;
        if (learner.Revision > previous)
        {
            log.Publish(new ClusterObservation(
                EventKind.LearnerAssigned,
                learner.Revision,
                id,
                node,
                operation,
                OperationRef: Reference(log, id == null ? OperationKind.MetadataReplacement : OperationKind.ReplicaMove, operation, learner.Revision)));
        }

        if (learner.ProofRevision > previous)
        {
            log.Publish(new ClusterObservation(
                EventKind.OperationProgress,
                learner.ProofRevision,
                id,
                node,
                operation,
                OperationRef: Reference(log, id == null ? OperationKind.MetadataReplacement : OperationKind.ReplicaMove, operation, learner.Revision)));
        }

        if (learner.PromotionRevision > previous)
        {
            log.Publish(new ClusterObservation(
                EventKind.VotersChanged,
                learner.PromotionRevision,
                id,
                node,
                operation,
                OperationRef: Reference(log, id == null ? OperationKind.MetadataReplacement : OperationKind.ReplicaMove, operation, learner.Revision)));
        }
    }

    private static void PublishRanges(ClusterEventLog log, ulong previous, RangeCatalogMetadata metadata)
    {
        if (metadata.Policy.Revision > previous)
            log.Publish(new ClusterObservation(EventKind.PolicyChanged, metadata.Policy.Revision));
        if (metadata.Removal is { } removal && removal.Revision > previous)
        {
            log.Publish(new ClusterObservation(
                EventKind.OperationProgress,
                removal.Revision,
                NodeId: removal.Request.NodeId,
                OperationId: removal.Request.OperationId,
                OperationRef: Reference(log, OperationKind.NodeRemoval, removal.Request.OperationId, removal.Revision)));
        }

        if (metadata.Expansion is { } expansion && Math.Max(expansion.Accepted, expansion.Completed) > previous)
        {
            log.Publish(new ClusterObservation(
                EventKind.OperationProgress,
                Math.Max(expansion.Accepted, expansion.Completed),
                expansion.Target,
                OperationId: expansion.Plan,
                OperationRef: Reference(log, OperationKind.Expansion, expansion.Plan, expansion.Accepted)));
        }

        foreach (var evaluation in metadata.Evaluations.AsSpan())
        {
            var revision = Math.Max(evaluation.Accepted, evaluation.Completed);
            if (revision > previous)
            {
                log.Publish(new ClusterObservation(
                    EventKind.OperationProgress,
                    revision,
                    OperationId: evaluation.OperationId,
                    OperationRef: Reference(log, OperationKind.PlacementEvaluation, evaluation.OperationId, evaluation.Accepted)));
            }
        }

        foreach (var transfer in metadata.Transfers.AsSpan())
        {
            var revision = Math.Max(transfer.Accepted, transfer.Completed);
            if (revision > previous)
            {
                log.Publish(new ClusterObservation(
                    EventKind.OperationProgress,
                    revision,
                    transfer.Plan.Group,
                    OperationId: transfer.Plan.Manual!.OperationId,
                    OperationRef: Reference(log, OperationKind.LeadershipTransfer, transfer.Plan.Manual.OperationId, transfer.Accepted)));
            }
        }

        PublishPlacement(log, previous, metadata);
    }

    private static void PublishPlacement(ClusterEventLog log, ulong previous, RangeCatalogMetadata metadata)
    {
        var queue = metadata.Placement;
        if (queue.AcceptedAt > previous)
        {
            log.Publish(new ClusterObservation(
                EventKind.OperationProgress,
                queue.AcceptedAt,
                OperationId: queue.Pending?.Id,
                OperationRef: Reference(log, OperationKind.Placement, queue.Pending?.Id, queue.AcceptedAt)));
        }

        if (queue.CompletedAt > previous)
        {
            log.Publish(new ClusterObservation(
                EventKind.OperationProgress,
                queue.CompletedAt,
                OperationId: queue.Completed?.Id,
                OperationRef: Reference(log, OperationKind.Placement, queue.Completed?.Id, queue.CompletedAcceptedAt)));
        }

        foreach (var decision in metadata.Decisions)
            PublishDecision(log, previous, decision);
    }

    private static void PublishDecision(ClusterEventLog log, ulong previous, RangeDecision decision)
    {
        var change = decision.Change;
        var parent = change.Parents[0];
        var progress = Math.Max(decision.Released, Math.Max(decision.Reservation, decision.Decision));
        if (progress > previous)
        {
            log.Publish(new ClusterObservation(
                EventKind.OperationProgress,
                progress,
                parent.Owner,
                OperationId: change.Attempt,
                RangeId: parent.Id,
                OperationRef: Reference(log, OperationKind.RangeChange, change.Attempt, decision.Reservation)));
        }

        if (decision.Published <= previous)
            return;

        var kind = (change.Parents.Length, change.Successors.Length) switch
        {
            (1, 2) => EventKind.RangeSplit,
            (2, 1) => EventKind.RangeMerged,
            _ => EventKind.OwnershipPublished,
        };
        var target = change.Successors[0];
        var publication = new ClusterObservation(
            kind,
            decision.Published,
            target.Owner,
            OperationId: change.Attempt,
            RangeId: target.Id,
            Term: decision.PublicationTerm,
            OperationRef: Reference(log, OperationKind.RangeChange, change.Attempt, decision.Reservation));
        log.Publish(publication);
        if (change.IsSplitTransfer)
            log.Publish(publication with { Kind = EventKind.OwnershipPublished, GroupId = change.Destination.Owner, RangeId = change.Destination.Id });
    }
}
