using System;
using Squirix.Server.Runtime.Contracts;
using Squirix.Transport.Wire;

namespace Squirix.Server.ClusterRuntime.Dynamic;

/// <summary>Derives the next admissible action from applied decisions, never from an RPC outcome.</summary>
internal static class RangePlacementProgress
{
    internal enum Step
    {
        /// <summary>Wait for the required evidence.</summary>
        Wait = 0,

        /// <summary>Apply a change to the range boundaries.</summary>
        Geometry = 1,

        /// <summary>Move the interval to another group.</summary>
        Transfer = 2,

        /// <summary>Close the completed change.</summary>
        Close = 3,
    }

    internal static bool CanReserve(CatalogCheckpoint state, RangeChange change)
    {
        var queue = state.Ranges!.Metadata.Placement;
        if (queue.Completed?.Id == change.Plan)
            return false;
        if (queue.Pending is not { } intent || intent.Id != change.Plan)
            return !queue.Pins(change.Parents[0].Owner) && !queue.Pins(change.Successors[0].Owner);
        if (!IsRange(intent))
            return false;

        var step = Resolve(state, intent, out var parent);
        return step switch
        {
            Step.Transfer => change is { IsTransfer: true, After: null } && change.Parents[0] == parent && change.Successors[0].Owner == Guid.ParseExact(intent.Target, "N"),
            Step.Geometry => Geometry(intent, change),

            // Only a published prefix can justify continuing a partially moved range.
            _ => change is { IsTransfer: true, After: not null } && state.Ranges.Metadata.Policy is { Paused: false, ObserveOnly: false } &&
                 RangeBatchLedger.CanContinue(state.Ranges.Metadata, change),
        };
    }

    internal static bool IsRange(RangePlacementIntent intent) =>
        intent.Kind is RangePlacementKind.Transfer or RangePlacementKind.Colocate or RangePlacementKind.SplitAndMove or RangePlacementKind.Merge;

    internal static Step Resolve(CatalogCheckpoint state, RangePlacementIntent intent, out RangeRoute parent)
    {
        parent = default;
        if (!IsRange(intent) || state.Ranges is not { } ranges || ranges.Metadata.Placement.Pending != intent)
            return Step.Wait;

        var last = LastDecision(ranges.Metadata, intent.Id);

        if (last == null)
            return ResolveInitial(state, intent, ranges, out parent);

        if (last.Released == 0)
            return Step.Wait;
        if (last.Change.IsTransfer)
        {
            // Terminal abort before publication leaves the original owner. After publication
            // an aborted suffix still needs its continuation, even on a replacement coordinator.
            var cursor = last.Aborted ? last.Change.After : last.Change.Through;
            return cursor == null ? Step.Close : Step.Wait;
        }

        if (last.Aborted || intent.Kind == RangePlacementKind.Merge)
            return Step.Close;

        // Only a released split makes its exact right child eligible. Recheck all current
        // placement constraints after the split, including map, configuration and policy.
        parent = last.Change.Successors[1];
        var transfer = intent with { Kind = RangePlacementKind.Transfer, Boundary = 0, MapRevision = last.Published, Range = parent.Id };
        var eligible = last.Published != 0 && last is { Applied: not null, Cleanup: not null } &&
                       last.Change.SourceConfiguration == RangeDecisionLedger.Configuration(state, intent.Group) && transfer.Eligible(state) &&
                       ranges.Routes.AsSpan().Contains(parent);
        return eligible ? Step.Transfer : Step.Close;
    }

    internal static bool Unused(RangeCatalogMetadata metadata, Guid plan)
    {
        foreach (var evaluation in metadata.Evaluations.AsSpan())
        {
            if (evaluation.Plan?.Id == plan)
                return false;
        }

        foreach (var item in metadata.Decisions)
        {
            if (item.Change.Plan == plan)
                return false;
        }

        return true;
    }

    internal static bool ValidHistory(RangeCatalogMetadata metadata, RangePlacementIntent intent, ulong accepted, ulong completed)
    {
        if (!IsRange(intent))
            return true;
        if (metadata.Decisions.IsDefault)
            return false;

        var parent = intent.Range;
        var geometry = intent.Kind is RangePlacementKind.SplitAndMove or RangePlacementKind.Merge;
        var terminal = false;
        var partial = false;
        var previous = accepted;
        foreach (var item in metadata.Decisions)
        {
            if (item?.Change is not { } change || change.Parents.IsDefaultOrEmpty || change.Successors.IsDefaultOrEmpty)
                return false;
            if (change.Plan != intent.Id)
                continue;
            if (!Follows(item, terminal, previous, completed))
                return false;
            previous = item.Released;

            if (!AdvanceHistory(intent, item, ref geometry, ref terminal, ref parent, ref partial))
                return false;
        }

        return completed == 0 || !partial;
    }

    private static bool AdvanceHistory(RangePlacementIntent intent, RangeDecision item, ref bool geometry, ref bool terminal, ref Guid parent, ref bool partial)
    {
        var change = item.Change;
        if (geometry)
        {
            if (!Geometry(intent, change))
                return false;
            geometry = false;
            terminal = item.Aborted || intent.Kind == RangePlacementKind.Merge;
            if (!terminal)
                parent = change.Successors[1].Id;
            return true;
        }

        if (!Continues(intent, change, parent, partial))
            return false;
        if (!item.Aborted)
            partial = change.Through != null;
        terminal = !partial;
        return true;
    }

    private static bool Continues(RangePlacementIntent intent, RangeChange change, Guid parent, bool partial) => change.IsTransfer && change.Parents[0].Id == parent &&
                                                                                                                 change.Parents[0].Owner == intent.Group &&
                                                                                                                 change.Successors[0].Owner == Guid.ParseExact(
                                                                                                                     intent.Target,
                                                                                                                     "N") && change.After != null == partial;

    private static bool Follows(RangeDecision item, bool terminal, ulong previous, ulong completed) =>
        !terminal && previous != 0 && item.Reservation > previous && (completed == 0 || (item.Released != 0 && item.Released < completed));

    private static bool Geometry(RangePlacementIntent intent, RangeChange change) => change.Parents[0].Owner == intent.Group && change.Successors[0].Owner == intent.Group &&
                                                                                     (intent.Kind == RangePlacementKind.SplitAndMove
                                                                                         ? change.Parents.Length == 1 && change.Parents[0].Id == intent.Range &&
                                                                                           change.Successors.Length == 2 && change.Successors[1].Start == intent.Boundary &&
                                                                                           change.Successors[1].Owner == intent.Group &&
                                                                                           change.Successors[0].End == intent.Boundary &&
                                                                                           change.Successors[1].Epoch != ulong.MaxValue
                                                                                         : intent.Kind == RangePlacementKind.Merge && change.Successors.Length == 1 &&
                                                                                           change.Parents.Length == 2 && change.Parents[1].Owner == intent.Group &&
                                                                                           ((change.Parents[0].Id == intent.Range && change.Parents[1].Id == intent.Neighbor) ||
                                                                                            (change.Parents[0].Id == intent.Neighbor && change.Parents[1].Id == intent.Range)));

    private static RangeDecision? LastDecision(RangeCatalogMetadata metadata, Guid plan)
    {
        RangeDecision? last = null;
        foreach (var item in metadata.Decisions)
        {
            if (item.Change.Plan == plan)
                last = item;
        }

        return last;
    }

    private static Step ResolveInitial(CatalogCheckpoint state, RangePlacementIntent intent, RangeCatalogState ranges, out RangeRoute parent)
    {
        parent = default;
        if (!intent.Eligible(state))
            return Step.Close;
        foreach (var route in ranges.Routes)
        {
            if (route.Id == intent.Range)
            {
                parent = route;
                return intent.Kind is RangePlacementKind.SplitAndMove or RangePlacementKind.Merge ? Step.Geometry : Step.Transfer;
            }
        }

        return Step.Close;
    }
}
