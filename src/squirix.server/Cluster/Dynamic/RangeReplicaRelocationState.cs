namespace Squirix.Server.Cluster.Dynamic;

/// <summary>Derive the next permitted step from a committed checkpoint, including after coordinator replacement.</summary>
internal static class RangeReplicaRelocationState
{
    internal enum Step
    {
        /// <summary>Wait for the required evidence.</summary>
        Wait = 0,

        /// <summary>Record the proposed assignment.</summary>
        Assign = 1,

        /// <summary>Withdraw the pending assignment.</summary>
        Withdraw = 2,

        /// <summary>Publish the ownership change.</summary>
        Publish = 3,

        /// <summary>Confirm the new assignment.</summary>
        Confirm = 4,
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
            return learner.Plan != Plan(intent) || learner.Proof == null
                ? Step.Wait
                : AuthorizedStep(learner.Promotion);
        }

        // A previous completed replacement may still occupy Learner until the next assignment.
        if (placement.Learner is { } prior && (prior.Promotion == null || prior.PromotionRevision >= accepted))
            return Step.Wait;

        var policy = ranges.Metadata.Policy;
        var withdraw = policy.Paused || policy.ObserveOnly || !policy.Execution.Replica ||
            intent.PolicyRevision != policy.Revision || intent.MapRevision != ranges.Revision;
        return withdraw ? Step.Withdraw : AdmissionStep(state, intent);
    }

    internal static bool CanClose(CatalogCheckpoint state, RangePlacementIntent intent, CatalogLearnerPromotion? observed) =>
        Resolve(state, intent) switch
        {
            Step.Withdraw => observed == null,
            Step.Confirm => observed != null && state.Groups!.FindPlacement(intent.Group)!.Learner!.Promotion == observed,
            _ => false,
        };

    private static Step AuthorizedStep(CatalogLearnerPromotion? promotion) => promotion == null ? Step.Publish : Step.Confirm;

    private static Step AdmissionStep(CatalogCheckpoint state, RangePlacementIntent intent) => intent.Eligible(state) ? Step.Assign : Step.Wait;
}
