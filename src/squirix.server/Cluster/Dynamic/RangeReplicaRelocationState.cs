using System;

namespace Squirix.Server.Cluster.Dynamic;

/// <summary>Derive the next permitted step from a committed checkpoint, including after coordinator replacement.</summary>
internal static class RangeReplicaRelocationState
{
    internal enum Step
    {
        Wait,
        Assign,
        Withdraw,
        Publish,
        Confirm,
    }

    internal static CatalogLearnerPlan Plan(RangePlacementIntent intent) =>
        new(intent.Id, intent.Group, intent.Target, intent.SourceNode);

    internal static Step Resolve(CatalogCheckpoint state, RangePlacementIntent intent)
    {
        if (intent.Kind != RangePlacementKind.Replica || !intent.HasShape() ||
            state.Ranges is not { } ranges || ranges.Metadata.Placement.Pending != intent ||
            state.Membership == null || state.Groups?.FindPlacement(intent.Group) is not { Proof: not null } placement)
            return Step.Wait;

        var accepted = ranges.Metadata.Placement.AcceptedAt;
        if (accepted == 0 || accepted > state.Revision || !placement.ValidHistory(state.Membership, state.Revision))
            return Step.Wait;

        if (placement.Learner is { } learner && learner.Revision > accepted)
        {
            // Once authorized, the learner and joint configuration must finish even while paused.
            if (learner.Plan != Plan(intent) || learner.Proof == null)
                return Step.Wait;
            return learner.Promotion == null ? Step.Publish : Step.Confirm;
        }

        // A previous completed replacement may still occupy Learner until the next assignment.
        if (placement.Learner is { } prior && (prior.Promotion == null || prior.PromotionRevision >= accepted))
            return Step.Wait;

        var policy = ranges.Metadata.Policy;
        if (policy.Paused || policy.ObserveOnly || !policy.Execution.Replica ||
            intent.PolicyRevision != policy.Revision || intent.MapRevision != ranges.Revision)
            return Step.Withdraw;

        return intent.Eligible(state) ? Step.Assign : Step.Wait;
    }

    internal static bool CanClose(CatalogCheckpoint state, RangePlacementIntent intent, CatalogLearnerPromotion? observed) =>
        Resolve(state, intent) switch
        {
            Step.Withdraw => observed == null,
            Step.Confirm => observed != null && state.Groups!.FindPlacement(intent.Group)!.Learner!.Promotion == observed,
            _ => false,
        };
}
