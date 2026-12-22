using System;
using System.IO;
using System.Text.Json.Serialization;

namespace Squirix.Server.Cluster.Dynamic;

/// <summary>One outstanding plan and one cluster-wide cooldown. Neither is an authorization for a data operation.</summary>
internal readonly record struct RangePlacementQueue(
    [property: JsonRequired] RangePlacementIntent? Pending,
    [property: JsonRequired] ulong AcceptedAt,
    [property: JsonRequired] RangePlacementIntent? Completed,
    [property: JsonRequired] ulong CompletedAt,
    [property: JsonRequired] ulong CompletedAcceptedAt)
{
    internal bool Pins(Guid group) =>
        Pending is { } intent && (group == intent.Group ||
            (RangePlacementProgress.IsRange(intent) && Guid.TryParseExact(intent.Target, "N", out var target) && target == group));

    [JsonInclude]
    public RangeLeadershipOutcome? Leadership { get; init; }

    [JsonInclude]
    public CatalogLearnerPromotion? Promotion { get; init; }

    // Restart the full interval when leadership changes or a new completion is observed.
    // Never replay local timestamps on another machine.
    internal bool Blocked(TimeProvider clock, long recoveredAt) =>
        Pending != null || (Completed != null && clock.GetElapsedTime(recoveredAt) < TimeSpan.FromSeconds(Completed.CooldownSeconds));

    internal void Validate(CatalogCheckpoint checkpoint, RangeCatalogPolicy policy)
    {
        if ((Completed?.Kind == RangePlacementKind.Leader) != (Leadership != null) ||
            (Leadership != null && !Leadership.Matches(Completed!)) ||
            (Promotion != null && (Completed?.Kind != RangePlacementKind.Replica ||
                Promotion.OperationId != Completed.Id || Promotion.GroupId != Completed.Group ||
                !Recorded(checkpoint.Groups?.FindPlacement(Completed.Group), Promotion))) ||
            (Pending == null) != (AcceptedAt == 0) || (Completed == null) != (CompletedAt == 0) ||
            (Completed == null) != (CompletedAcceptedAt == 0) || CompletedAt > checkpoint.Revision ||
            (Pending != null && (AcceptedAt <= CompletedAt || Pending.Id == Completed?.Id || !Valid(Pending, AcceptedAt))) ||
            (Completed != null && (CompletedAt <= CompletedAcceptedAt || !Valid(Completed, CompletedAcceptedAt))) ||
            (Pending != null && (!RangePlacementProgress.ValidHistory(checkpoint.Ranges!.Metadata, Pending, AcceptedAt, 0) ||
                Conflicts(checkpoint, Pending))) ||
            (Completed != null && !RangePlacementProgress.ValidHistory(checkpoint.Ranges!.Metadata, Completed, CompletedAcceptedAt, CompletedAt)))
            throw new InvalidDataException("Invalid placement intent or cooldown.");

        static bool Conflicts(CatalogCheckpoint state, RangePlacementIntent intent)
        {
            if (!RangePlacementProgress.IsRange(intent))
                return RangeGroupLifecycle.IsDraining(state, intent.Group) || RangeDecisionLedger.Uses(state, intent.Group);

            return Busy(intent.Group) || (intent.Kind != RangePlacementKind.Merge && Busy(Guid.ParseExact(intent.Target, "N")));

            bool Busy(Guid group) => RangeDecisionLedger.Configuration(state, group) == 0 ||
                RangeGroupLifecycle.IsRetired(state, group) || RangeGroupLifecycle.IsDraining(state, group) ||
                RangeDecisionLedger.Uses(state, group, intent.Id);
        }

        static bool Recorded(CatalogGroupPlacement? placement, CatalogLearnerPromotion promoted)
        {
            if (placement == null)
                return false;
            if (placement.Learner?.Promotion == promoted)
                return true;
            foreach (var previous in placement.PriorLearners)
            {
                if (previous.Promotion == promoted)
                    return true;
            }

            return false;
        }

        bool Valid(RangePlacementIntent intent, ulong at) =>
            intent.HasShape() && intent.MapRevision < at && intent.PolicyRevision < at &&
            intent.MapRevision <= checkpoint.Ranges!.Revision && intent.PolicyRevision <= policy.Revision &&
            at <= checkpoint.Revision;
    }

    internal void ValidateSuccessor(RangePlacementQueue next, ulong previous)
    {
        if (next.CompletedAt < CompletedAt ||
            (next.CompletedAt <= previous &&
                (next.CompletedAt != CompletedAt || next.CompletedAcceptedAt != CompletedAcceptedAt || next.Completed != Completed ||
                 next.Leadership != Leadership || next.Promotion != Promotion)) ||
            (next.AcceptedAt != 0 && next.AcceptedAt <= previous && (next.Pending != Pending || next.AcceptedAt != AcceptedAt)) ||
            (Pending != null && next.CompletedAt <= previous && (Pending != next.Pending || AcceptedAt != next.AcceptedAt)) ||
            (next.CompletedAt > previous && next.CompletedAcceptedAt <= previous &&
                (next.Completed != Pending || next.CompletedAcceptedAt != AcceptedAt)) ||
            (Pending != null && next.CompletedAcceptedAt > previous && next.CompletedAcceptedAt - previous < 2))
            throw new InvalidDataException("Catalog successor lost placement intent or cooldown evidence.");
    }
}

internal sealed record RangePlacementIntentCommand(
    ulong ExpectedRevision, RangePlacementIntent Intent, bool Complete = false, ulong AfterCooldown = 0,
    bool AssignReplica = false, CatalogLearnerPromotion? Promoted = null, RangeLeadershipOutcome? Leadership = null,
    bool WithdrawTransfer = false)
{
    internal bool HasShape() => ExpectedRevision != 0 && Intent?.HasShape() == true &&
        (!(Complete || AssignReplica) || AfterCooldown == 0) &&
        (!WithdrawTransfer || (Complete && Intent.Kind is RangePlacementKind.Transfer or RangePlacementKind.Colocate or RangePlacementKind.SplitAndMove)) &&
        ((Complete && Intent.Kind == RangePlacementKind.Leader) == (Leadership != null)) &&
        (Leadership == null || Leadership.Matches(Intent)) &&
        (!AssignReplica || (!Complete && Intent.Kind == RangePlacementKind.Replica)) &&
        (Promoted == null || (Complete && Intent.Kind == RangePlacementKind.Replica &&
            Promoted.GroupId == Intent.Group && Promoted.OperationId == Intent.Id));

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
            if (queue.Pending != Intent ||
                (RangePlacementProgress.IsRange(Intent) &&
                    RangePlacementProgress.Resolve(state, Intent, out _) !=
                        (WithdrawTransfer ? RangePlacementProgress.Step.Transfer : RangePlacementProgress.Step.Close)) ||
                (Intent.Kind == RangePlacementKind.Leader && Leadership?.Current(state, Intent) != true) ||
                (Intent.Kind == RangePlacementKind.Replica &&
                !RangeReplicaRelocationState.CanClose(state, Intent, Promoted)))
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

        return state with { Revision = index, Ranges = ranges with { Metadata = ranges.Metadata with { Placement = queue } } };
    }
}
