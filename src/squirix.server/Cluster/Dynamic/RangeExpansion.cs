using System;
using System.IO;
using Squirix.Server.Runtime.Contracts;
using Squirix.Transport.Wire;

namespace Squirix.Server.Cluster.Dynamic;

/// <summary>An explicit equal-share expansion of the founding map, independent of automatic hot-range proposals.</summary>
/// <param name="Target">Destination group.</param>
/// <param name="Plan">Expansion identifier.</param>
/// <param name="Accepted">Acceptance revision.</param>
/// <param name="Completed">Completion revision, or zero while active.</param>
internal sealed record RangeExpansion(Guid Target, Guid Plan, ulong Accepted, ulong Completed = 0)
{
    internal static RangeExpansion? Begin(CatalogCheckpoint state, Guid target, ulong index)
    {
        if (state.Ranges is not { Revision: > 0 } ranges ||
            ranges.Metadata is not
            {
                Expansion: null, NamespaceQuota: { } quota, Placement.Pending: null,
                Budget: { } budget, Policy: { Paused: false, ObserveOnly: false, Execution: { Transfer: true, Split: true } },
            }
            ||
            ranges.Routes.Length != quota.InitialGroups || !ranges.Metadata.Overlays.IsEmpty ||
            state.Groups?.FindPlacement(target) is not { Proof: not null } placement ||
            !Ready(target) || !RangePlacementProgress.Unused(ranges.Metadata, placement.Plan.OperationId) ||
            RangeExpansionProgress.Resolve(state, target, out _, out _) != RangeExpansionProgress.Step.Split)
            return null;

        foreach (var route in ranges.Routes)
        {
            if (!Ready(route.Owner) || !budget.AllowsTransfer(state, route.Owner, target))
                return null;
        }

        return new RangeExpansion(target, placement.Plan.OperationId, index);

        bool Ready(Guid group)
        {
            return !RangeDecisionLedger.Uses(state, group) &&
                !RangeGroupLifecycle.IsDraining(state, group) && RangeDecisionLedger.Configuration(state, group) != 0;
        }
    }

    internal static void ValidateSuccessor(RangeExpansion? before, RangeExpansion? next, ulong previous)
    {
        var invalid = before == null
            ? next?.Accepted <= previous
            : next == null || before != next with { Completed = before.Completed } || before.CompletionRegressed(next, previous);
        if (invalid)
            throw new InvalidDataException("Range expansion history regressed.");
    }

    internal bool Pins(CatalogCheckpoint state, Guid group)
    {
        if (Completed != 0)
            return false;
        if (Target == group)
            return true;
        foreach (var route in state.Ranges!.Routes)
        {
            if (route.Owner == group)
                return true;
        }

        return false;
    }

    internal void Validate(CatalogCheckpoint state)
    {
        if (Plan == Guid.Empty || Accepted == 0 || Accepted > state.Revision ||
            state.Groups?.FindPlacement(Target) is not { Proof: not null } group ||
            group.Plan.OperationId != Plan || group.ReadyRevision >= Accepted ||
            (Completed != 0 && (Completed <= Accepted || Completed > state.Revision)) ||
            (Completed == 0 && state.Ranges!.Metadata.Placement.Pending != null))
            throw new InvalidDataException("Invalid range expansion identity or progress.");
        RangeExpansionProgress.ValidateHistory(state, this);
    }

    internal bool CanReserve(CatalogCheckpoint state, RangeChange change)
    {
        if (Completed != 0)
            return change.Plan != Plan;
        if (change.Plan != Plan || !Available(state) || change.Parents.Length != 1)
            return false;
        var step = RangeExpansionProgress.Resolve(state, Target, out var move, out var right);
        return step == RangeExpansionProgress.Step.Split
            ? change.Parents[0] == move.Parent && change.Successors.Length == 2 &&
                change.Successors[0].End == move.Cut && change.Successors[1].Start == move.Cut
            : step == RangeExpansionProgress.Step.Transfer && change.IsTransfer && change.Parents[0] == right &&
                change.Successors[0].Owner == Target;
    }

    internal RangeCatalogCommand? Split(CatalogCheckpoint state)
    {
        if (!Available(state) || RangeExpansionProgress.Resolve(state, Target, out var move, out _) != RangeExpansionProgress.Step.Split)
            return null;

        var parent = move.Parent;
        var configuration = RangeDecisionLedger.Configuration(state, parent.Owner);
        var left = parent with { Id = Guid.NewGuid(), End = move.Cut, Epoch = parent.Epoch + 1 };
        var right = parent with { Id = Guid.NewGuid(), Start = move.Cut, Epoch = parent.Epoch + 1 };
        return new RangeCatalogCommand(RangeCatalogAction.Reserve, state.Revision, new RangeChange(
            Plan,
            Guid.NewGuid(),
            configuration,
            configuration,
            [parent],
            [left, right]));
    }

    internal RangeTransferIdentity? Transfer(CatalogCheckpoint state)
    {
        RangeRoute right = default;
        var unavailable = !Available(state) || !state.Ranges!.Metadata.Overlays.IsEmpty ||
            RangeExpansionProgress.Resolve(state, Target, out _, out right) != RangeExpansionProgress.Step.Transfer;
        return unavailable
            ? null
            : new RangeTransferIdentity(
                state.ClusterId,
                Plan,
                Guid.NewGuid(),
                right,
                right.Start,
                right.End,
                Target,
                RangeDecisionLedger.Configuration(state, right.Owner),
                RangeDecisionLedger.Configuration(state, Target),
                null,
                null);
    }

    /// <summary>
    /// A replacement leader must not spin on an indivisible value or receipt set.
    /// Retry once at single-tuple granularity. A policy edit allows another attempt.
    /// </summary>
    /// <param name="metadata">The catalog metadata.</param>
    /// <returns>The number of export failures.</returns>
    internal int ExportFailures(RangeCatalogMetadata metadata)
    {
        if (Completed != 0)
            return 0;
        var failures = 0;
        for (var i = metadata.Decisions.Length - 1; i >= 0; i--)
        {
            var item = metadata.Decisions[i];
            if (item.Change.Plan != Plan || item.Released == 0)
                continue;
            if (item.Released <= metadata.Policy.Revision || !item.Aborted || !item.Change.IsTransfer)
                break;
            if (++failures == 2)
                break;
        }

        return failures;
    }

    private bool CompletionRegressed(RangeExpansion next, ulong previous) =>
        Completed != 0 ? next.Completed != Completed : next.Completed != 0 && next.Completed <= previous;

    private bool Available(CatalogCheckpoint state)
    {
        if (Completed != 0 || state.Ranges!.Metadata.Policy is not { Paused: false, ObserveOnly: false, Execution: { Transfer: true, Split: true } })
            return false;
        if (ExportFailures(state.Ranges.Metadata) >= 2)
            return false;
        foreach (var item in state.Ranges.Metadata.Decisions)
        {
            if (item.Released == 0)
                return false;
        }

        return true;
    }
}
