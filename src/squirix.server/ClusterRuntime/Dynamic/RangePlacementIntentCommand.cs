namespace Squirix.Server.ClusterRuntime.Dynamic;

internal sealed record RangePlacementIntentCommand(
    ulong ExpectedRevision,
    RangePlacementIntent Intent,
    bool Complete = false,
    ulong AfterCooldown = 0,
    bool AssignReplica = false,
    CatalogLearnerPromotion? Promoted = null,
    RangeLeadershipOutcome? Leadership = null,
    bool WithdrawTransfer = false)
{
    internal CatalogCheckpoint Apply(CatalogCheckpoint state, ulong index)
    {
        if (state.Ranges is not { } ranges || state.Revision != ExpectedRevision || index <= ExpectedRevision)
            return state;

        var queue = ranges.Metadata.Placement;
        if (AssignReplica)
        {
            if (RangeReplicaRelocationState.Resolve(state, Intent) != RangeReplicaRelocationState.Step.Assign)
                return state;

            var groups = state.Groups!.AssignLearner(RangeReplicaRelocationState.Plan(Intent), state.Membership!, index);
            return state with { Revision = index, Groups = groups };
        }

        if (Complete)
        {
            // Recovery may close the exact pending work even after an operator pause or policy change.
            if (!CanComplete(state, queue.Pending))
                return state;

            queue = new RangePlacementQueue(null, 0, Intent, index, queue.AcceptedAt)
            {
                Leadership = Leadership,
                Promotion = Promoted,
            };
        }
        else
        {
            // The leader checks elapsed time before proposing. Replay checks only the committed generation.
            if (ranges.Metadata.Expansion is { Completed: 0 } || queue.Pending != null || queue.CompletedAt != AfterCooldown || queue.Completed?.Id == Intent.Id ||
                !RangePlacementProgress.Unused(ranges.Metadata, Intent.Id) || !Intent.Eligible(state))
                return state;

            queue = queue with { Pending = Intent, AcceptedAt = index };
        }

        var metadata = ranges.Metadata with { Placement = queue };
        return Intent.Manual != null && !LeadershipReceipt.TryRecord(state, Intent, index, Leadership, ref metadata)
            ? state
            : state with { Revision = index, Ranges = ranges with { Metadata = metadata } };
    }

    internal bool HasShape() => ExpectedRevision != 0 && Intent?.HasShape() == true && (!(Complete || AssignReplica) || AfterCooldown == 0) &&
                                (!WithdrawTransfer || (Complete && Intent.Kind is RangePlacementKind.Transfer or RangePlacementKind.Colocate or RangePlacementKind.SplitAndMove)) &&
                                (Complete && Intent.Kind == RangePlacementKind.Leader) == (Leadership != null) && Leadership?.Matches(Intent) != false &&
                                (!AssignReplica || (!Complete && Intent.Kind == RangePlacementKind.Replica)) && (Promoted == null ||
                                                                                                                 (Complete && Intent.Kind == RangePlacementKind.Replica &&
                                                                                                                  Promoted.GroupId == Intent.Group &&
                                                                                                                  Promoted.OperationId == Intent.Id));

    private bool CanComplete(CatalogCheckpoint state, RangePlacementIntent? pending)
    {
        return !(pending != Intent ||
                 (RangePlacementProgress.IsRange(Intent) && RangePlacementProgress.Resolve(state, Intent, out _) !=
                     (WithdrawTransfer ? RangePlacementProgress.Step.Transfer : RangePlacementProgress.Step.Close)) ||
                 (Intent.Kind == RangePlacementKind.Leader && Leadership?.Current(state, Intent) != true) ||
                 (Intent.Kind == RangePlacementKind.Replica && !RangeReplicaRelocationState.CanClose(state, Intent, Promoted)));
    }
}
