using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.IO;
using System.Text.Json;

namespace Squirix.Server.ClusterRuntime.Dynamic;

internal sealed record PlacementEvaluation(
    Guid OperationId,
    Guid Attempt,
    ulong CatalogRevision,
    ulong PolicyRevision,
    ulong Accepted = 0,
    ulong Term = 0,
    EvaluationResult Result = EvaluationResult.Pending,
    RangePlacementIntent? Plan = null,
    ulong Completed = 0)
{
    internal const int Limit = 128;
    private const int ByteLimit = 256 * 1024;

    internal static void Validate(CatalogCheckpoint state)
    {
        var metadata = state.Ranges!.Metadata;
        var history = metadata.Evaluations;
        var queue = metadata.Placement;
        if (history.IsDefaultOrEmpty && !Linked(queue.Pending) && !Linked(queue.Completed))
            return;

        var ids = new HashSet<Guid>();
        var attempts = new HashSet<Guid>();
        var plans = new HashSet<Guid>();
        ulong last = 0;
        foreach (var item in history.AsSpan())
        {
            if (item?.ValidRecord(state, last) != true || !ids.Add(item.OperationId) || !attempts.Add(item.Attempt) ||
                (item.Plan != null && !plans.Add(item.Plan.Id)))
                throw new InvalidDataException("Invalid placement evaluation history.");

            last = item.Completed == 0 ? ulong.MaxValue : item.Completed;
        }

        if (!Fits(history) || !Bound(history, queue.Pending, queue.AcceptedAt) || !Bound(history, queue.Completed, queue.CompletedAcceptedAt))
            throw new InvalidDataException("Invalid placement evaluation binding.");
    }

    internal static void ValidateSuccessor(ImmutableArray<PlacementEvaluation> prior, ImmutableArray<PlacementEvaluation> next, ulong previous)
    {
        if (prior.IsDefault != next.IsDefault || prior.AsSpan().Length > next.AsSpan().Length)
            throw new InvalidDataException("Placement evaluation history was lost.");

        for (var i = 0; i < next.AsSpan().Length; i++)
        {
            var item = next[i];
            if (i >= prior.Length
                    ? item.Accepted <= previous
                    : prior[i] != item && (prior[i].Completed != 0 || item.Completed <= previous || item.Claim() != prior[i]))
                throw new InvalidDataException("Placement evaluation evidence was rewritten.");
        }
    }

    internal static bool Fits(ImmutableArray<PlacementEvaluation> history) => history.IsDefaultOrEmpty ||
        (history.Length <= Limit && JsonSerializer.SerializeToUtf8Bytes(history, RangeCatalogJsonContext.Default.Evaluations).Length <=
            ByteLimit - (history[^1].Completed == 0 ? 4096 : 0));

    internal bool ValidCommand() => Completed == 0 && ValidIdentity() && (Accepted == 0
        ? Term == 0 && Result == EvaluationResult.Pending && Plan == null
        : Accepted > CatalogRevision && Term > 0 && Result != EvaluationResult.Pending && ValidResult());

    internal CatalogCheckpoint Apply(CatalogCheckpoint state, ulong index, ulong term)
    {
        if (state.Ranges is not { Metadata.Evaluations.IsDefault: false } ranges || !CanApply(state, index, term))
            return state;

        var metadata = ranges.Metadata;
        var history = metadata.Evaluations;
        if (Accepted == 0)
        {
            if (!CanClaim(state))
                return state;

            history = history.Add(this with { Accepted = index, Term = term });
            if (!Fits(history))
                return state;
        }
        else
        {
            if (metadata.PendingEvaluation != Claim() || !CanClose(state, term))
                return state;

            if (ApplyPlan(state, index) is not { } updated)
                return state;

            metadata = updated;

            history = history.SetItem(history.Length - 1, this with { Completed = index });
        }

        return state with { Revision = index, Ranges = ranges with { Metadata = metadata with { Evaluations = history } } };
    }

    private static bool Linked(RangePlacementIntent? plan) => plan != null && plan.EvaluationId != Guid.Empty;

    private static bool Bound(ImmutableArray<PlacementEvaluation> history, RangePlacementIntent? plan, ulong accepted)
    {
        if (!Linked(plan))
            return true;
        foreach (var item in history.AsSpan())
        {
            if (item.Plan == plan && item.Completed == accepted)
                return true;
        }

        return false;
    }

    private PlacementEvaluation Claim() => this with { Result = EvaluationResult.Pending, Plan = null, Completed = 0 };

    private RangeCatalogMetadata? ApplyPlan(CatalogCheckpoint state, ulong index)
    {
        var metadata = state.Ranges!.Metadata;
        if (Plan == null)
            return metadata;

        var place = new RangePlacementIntentCommand(Accepted, Plan, AfterCooldown: metadata.Placement.CompletedAt);
        var applied = place.Apply(state, index);
        return applied.Revision == index ? applied.Ranges!.Metadata : null;
    }

    private bool CanApply(CatalogCheckpoint state, ulong index, ulong term) => index > state.Revision && term != 0 && ValidCommand();

    private bool CanClaim(CatalogCheckpoint state)
    {
        var metadata = state.Ranges!.Metadata;
        if (CatalogRevision != state.Revision || PolicyRevision != metadata.Policy.Revision || metadata.PendingEvaluation != null ||
            metadata.Evaluations.Length >= Limit || metadata.Removal != null)
            return false;

        foreach (var item in metadata.Evaluations)
        {
            if (item.OperationId == OperationId || item.Attempt == Attempt)
                return false;
        }

        return true;
    }

    private bool CanClose(CatalogCheckpoint state, ulong term) => Result switch
    {
        EvaluationResult.Unknown => term >= Term,
        EvaluationResult.Superseded => term == Term && state.Revision > Accepted,
        _ => term == Term && state.Revision == Accepted && state.Ranges!.Metadata.Policy.Revision == PolicyRevision,
    };

    private bool ValidIdentity() => OperationId != Guid.Empty && Attempt != Guid.Empty && PolicyRevision != 0 && PolicyRevision <= CatalogRevision;

    private bool ValidResult() => Enum.IsDefined(Result) && (Result == EvaluationResult.Proposed
        ? Plan is { Manual: null } && Plan.HasShape() && Plan.EvaluationId == OperationId && Plan.PolicyRevision == PolicyRevision && Plan.MapRevision <= CatalogRevision
        : Plan == null);

    private bool ValidRecord(CatalogCheckpoint state, ulong previous)
    {
        if (!ValidIdentity() || !ValidResult() || Term == 0 || CatalogRevision < previous || Accepted <= CatalogRevision ||
            Accepted > state.Revision || PolicyRevision > state.Ranges!.Metadata.Policy.Revision)
            return false;

        var queue = state.Ranges.Metadata.Placement;
        return Result == EvaluationResult.Pending
            ? Completed == 0
            : Completed > Accepted && Completed <= state.Revision &&
              (Plan == null || (queue.Pending == Plan && queue.AcceptedAt == Completed) || (queue.Completed == Plan && queue.CompletedAcceptedAt == Completed) ||
               queue.CompletedAcceptedAt > Completed);
    }
}
