using System;
using System.IO;
using System.Text.Json.Serialization;

namespace Squirix.Server.ClusterRuntime.Dynamic;

/// <summary>One outstanding plan and one cluster-wide cooldown. Neither is an authorization for a data operation.</summary>
/// <param name="Pending">Outstanding intent.</param>
/// <param name="AcceptedAt">Acceptance revision of the pending intent.</param>
/// <param name="Completed">Last completed intent.</param>
/// <param name="CompletedAt">Completion revision.</param>
/// <param name="CompletedAcceptedAt">Acceptance revision of the completed intent.</param>
internal readonly record struct RangePlacementQueue(
    [property: JsonRequired]
    RangePlacementIntent? Pending,
    [property: JsonRequired]
    ulong AcceptedAt,
    [property: JsonRequired]
    RangePlacementIntent? Completed,
    [property: JsonRequired]
    ulong CompletedAt,
    [property: JsonRequired]
    ulong CompletedAcceptedAt)
{
    [JsonInclude]
    internal RangeLeadershipOutcome? Leadership { get; init; }

    [JsonInclude]
    internal CatalogLearnerPromotion? Promotion { get; init; }

    /// <summary>
    /// Restart the full interval when leadership changes or a new completion is observed.
    /// Never replay local timestamps on another machine.
    /// </summary>
    /// <param name="clock">The time source for the observation.</param>
    /// <param name="recoveredAt">The timestamp of recovery.</param>
    /// <returns>Whether the recovery interval still blocks the operation.</returns>
    internal bool Blocked(TimeProvider clock, long recoveredAt) =>
        Pending != null || (Completed != null && clock.GetElapsedTime(recoveredAt) < TimeSpan.FromSeconds(Completed.CooldownSeconds));

    internal bool Pins(Guid group) => Pending is { } intent &&
                                      (group == intent.Group ||
                                       (RangePlacementProgress.IsRange(intent) && Guid.TryParseExact(intent.Target, "N", out var target) && target == group));

    internal void Validate(CatalogCheckpoint checkpoint, RangeCatalogPolicy policy)
    {
        if (Completed?.Kind == RangePlacementKind.Leader != (Leadership != null) || Leadership?.Matches(Completed!) == false ||
            (Promotion != null && (Completed?.Kind != RangePlacementKind.Replica || Promotion.OperationId != Completed.Id || Promotion.GroupId != Completed.Group ||
                                   !Recorded(checkpoint.Groups?.FindPlacement(Completed.Group), Promotion))) || Pending == null != (AcceptedAt == 0) ||
            Completed == null != (CompletedAt == 0) || Completed == null != (CompletedAcceptedAt == 0) || CompletedAt > checkpoint.Revision ||
            (Pending != null && (AcceptedAt <= CompletedAt || Pending.Id == Completed?.Id || !Valid(Pending, AcceptedAt))) ||
            (Completed != null && (CompletedAt <= CompletedAcceptedAt || !Valid(Completed, CompletedAcceptedAt))) ||
            (Pending != null && (!RangePlacementProgress.ValidHistory(checkpoint.Ranges!.Metadata, Pending, AcceptedAt, 0) || Conflicts(checkpoint, Pending))) ||
            (Completed != null && !RangePlacementProgress.ValidHistory(checkpoint.Ranges!.Metadata, Completed, CompletedAcceptedAt, CompletedAt)))
            throw new InvalidDataException("Invalid placement intent or cooldown.");
        return;

        static bool Conflicts(CatalogCheckpoint state, RangePlacementIntent intent)
        {
            return !RangePlacementProgress.IsRange(intent)
                ? RangeGroupLifecycle.IsDraining(state, intent.Group) || RangeDecisionLedger.Uses(state, intent.Group)
                : Busy(intent.Group) || (intent.Kind != RangePlacementKind.Merge && Busy(Guid.ParseExact(intent.Target, "N")));

            bool Busy(Guid group)
            {
                return RangeDecisionLedger.Configuration(state, group) == 0 || RangeGroupLifecycle.IsRetired(state, group) || RangeGroupLifecycle.IsDraining(state, group) ||
                       RangeDecisionLedger.Uses(state, group, intent.Id);
            }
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

        bool Valid(RangePlacementIntent intent, ulong at)
        {
            return intent.HasShape() && intent.MapRevision < at && intent.PolicyRevision < at && intent.MapRevision <= checkpoint.Ranges!.Revision &&
                   intent.PolicyRevision <= policy.Revision && at <= checkpoint.Revision;
        }
    }

    internal void ValidateSuccessor(in RangePlacementQueue next, ulong previous)
    {
        if (next.CompletedAt < CompletedAt ||
            (next.CompletedAt <= previous && (next.CompletedAt != CompletedAt || next.CompletedAcceptedAt != CompletedAcceptedAt || next.Completed != Completed ||
                                              next.Leadership != Leadership || next.Promotion != Promotion)) ||
            (next.AcceptedAt != 0 && next.AcceptedAt <= previous && (next.Pending != Pending || next.AcceptedAt != AcceptedAt)) ||
            (Pending != null && next.CompletedAt <= previous && (Pending != next.Pending || AcceptedAt != next.AcceptedAt)) ||
            (next.CompletedAt > previous && next.CompletedAcceptedAt <= previous && (next.Completed != Pending || next.CompletedAcceptedAt != AcceptedAt)) ||
            (Pending != null && next.CompletedAcceptedAt > previous && next.CompletedAcceptedAt - previous < 2))
            throw new InvalidDataException("Catalog successor lost placement intent or cooldown evidence.");
    }
}
