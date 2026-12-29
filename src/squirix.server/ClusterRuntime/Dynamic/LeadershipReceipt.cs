using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.IO;
using System.Text.Json;

namespace Squirix.Server.ClusterRuntime.Dynamic;

internal sealed record LeadershipReceipt(RangePlacementIntent Plan, ulong Accepted, ulong Completed = 0, RangeLeadershipOutcome? Outcome = null)
{
    internal const int Limit = 128;
    private const int ByteLimit = 256 * 1024;
    private const int OutcomeReserve = 2048;

    internal static bool TryRecord(CatalogCheckpoint state, RangePlacementIntent plan, ulong index, RangeLeadershipOutcome? outcome, ref RangeCatalogMetadata metadata)
    {
        var history = metadata.Transfers;
        if (history.IsDefault || !plan.Manual!.Current(state, plan))
            return false;

        if (outcome == null)
        {
            if (history.Length >= Limit || metadata.Removal != null)
                return false;
            if (Conflicts(history, plan))
                return false;

            history = history.Add(new LeadershipReceipt(plan, index));
            if (!Fits(history))
                return false;
        }
        else
        {
            if (history.IsEmpty || history[^1].Plan != plan || history[^1].Completed != 0 || outcome.Configuration != plan.Manual.Configuration)
                return false;
            history = history.SetItem(history.Length - 1, history[^1] with { Completed = index, Outcome = outcome });
        }

        metadata = metadata with { Transfers = history };
        return true;
    }

    internal static void Validate(CatalogCheckpoint state)
    {
        var metadata = state.Ranges!.Metadata;
        var history = metadata.Transfers;
        var queue = metadata.Placement;
        if (history.IsDefaultOrEmpty && queue.Pending?.Manual == null && queue.Completed?.Manual == null)
            return;

        var operations = new HashSet<Guid>();
        var intents = new HashSet<Guid>();
        ulong last = 0;
        LeadershipReceipt? active = null;
        LeadershipReceipt? closed = null;
        foreach (var item in history.AsSpan())
        {
            if (item?.Plan?.Manual is not { } binding || active != null || !item.Valid(state, last) ||
                !operations.Add(binding.OperationId) || !intents.Add(item.Plan.Id))
                throw new InvalidDataException("Invalid leadership transfer history.");

            if (item.Completed == 0)
            {
                active = item;
            }
            else
            {
                last = item.Completed;
                closed = item;
            }
        }

        if (!Fits(history) || !MatchesQueue(in queue, active, closed))
            throw new InvalidDataException("Leadership history differs from the placement queue.");
    }

    internal static void ValidateSuccessor(ImmutableArray<LeadershipReceipt> prior, ImmutableArray<LeadershipReceipt> next, ulong previous)
    {
        if (prior.IsDefault != next.IsDefault || prior.AsSpan().Length > next.AsSpan().Length)
            throw new InvalidDataException("Leadership transfer history was lost.");

        for (var i = 0; i < next.AsSpan().Length; i++)
        {
            var item = next[i];
            if (i >= prior.Length
                    ? item.Accepted <= previous
                    : prior[i] != item && (prior[i].Completed != 0 || item.Completed <= previous || item.Plan != prior[i].Plan || item.Accepted != prior[i].Accepted))
                throw new InvalidDataException("Leadership transfer evidence was rewritten.");
        }
    }

    internal static bool Fits(ImmutableArray<LeadershipReceipt> history) => history.IsDefaultOrEmpty ||
        (history.Length <= Limit && JsonSerializer.SerializeToUtf8Bytes(history, RangeCatalogJsonContext.Default.Transfers).Length <=
            ByteLimit - (history[^1].Completed == 0 ? OutcomeReserve : 0));

    private static bool MatchesQueue(in RangePlacementQueue queue, LeadershipReceipt? active, LeadershipReceipt? closed)
    {
        var last = closed?.Completed ?? 0;
        return !(active?.Plan != (queue.Pending?.Manual == null ? null : queue.Pending) ||
            (active != null && active.Accepted != queue.AcceptedAt) || last > queue.CompletedAt ||
            (queue.Completed?.Manual != null && (closed?.Plan != queue.Completed || closed.Accepted != queue.CompletedAcceptedAt ||
                                                 last != queue.CompletedAt || closed.Outcome != queue.Leadership)) ||
            (last != 0 && last == queue.CompletedAt && queue.Completed?.Manual == null));
    }

    private static bool Conflicts(ImmutableArray<LeadershipReceipt> history, RangePlacementIntent plan)
    {
        foreach (var item in history)
        {
            if (item.Plan.Id == plan.Id || item.Plan.Manual!.OperationId == plan.Manual!.OperationId || item.Completed == 0)
                return true;
        }

        return false;
    }

    private bool Valid(CatalogCheckpoint state, ulong previous)
    {
        var binding = Plan.Manual!;
        var invalid = !Plan.HasShape() || Accepted <= previous || Accepted > state.Revision || Plan.MapRevision >= Accepted || Plan.PolicyRevision >= Accepted ||
            state.Membership?.HistoricalAdmission(Plan.SourceNode)?.Node.Incarnation != binding.SourceIncarnation ||
            state.Membership.HistoricalAdmission(Plan.Target)?.Node.Incarnation != binding.TargetIncarnation || state.Groups?.FindPlacement(Plan.Group) == null;
        return !invalid && (Outcome == null
            ? Completed == 0 && binding.Current(state, Plan)
            : Completed > Accepted && Completed <= state.Revision && Outcome.Configuration == binding.Configuration && Outcome.Matches(Plan) &&
              state.Membership!.HistoricalAdmission(Outcome.Winner) != null);
    }
}
