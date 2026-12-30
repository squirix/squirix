using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.IO;
using Squirix.Server.Runtime.Contracts;
using Squirix.Transport.Wire;

namespace Squirix.Server.ClusterRuntime.Dynamic;

/// <summary>Pure committed catalog reducer. A failed compare-and-set consumes no placement or ownership rights.</summary>
internal static class RangeDecisionLedger
{
    internal static CatalogCheckpoint Apply(CatalogCheckpoint state, RangeCatalogCommand command, ulong index, ulong term)
    {
        if (term == 0 || state.Ranges is not { } ranges || !command.HasShape())
            throw new InvalidDataException("Invalid range catalog command.");

        if (state.Revision != command.ExpectedRevision || index <= state.Revision)
            return state;

        var metadata = ranges.Metadata;
        switch (command.Action)
        {
            case RangeCatalogAction.AssignReplica:
                return AssignReplica(state, ranges, command, index);
            case RangeCatalogAction.Expand:
                if (RangeExpansion.Begin(state, command.Group, index) is not { } expansion)
                    return state;
                metadata = metadata with { Expansion = expansion };
                break;
            case RangeCatalogAction.Grant:
                return RangeGrantLedger.Apply(state, command, new HandoffLogPosition(index, term));
            case RangeCatalogAction.Initial:
                if (ranges.Revision != 0)
                    return state;
                var initial = RangeInitialPlacement.Create(state, index, command.Owners, command.Ids);
                return state with { Revision = index, Ranges = ranges with { Revision = index, Routes = initial } };
            case RangeCatalogAction.UpdateBudget:
                return ApplyBudget(state, ranges, command.Host!, index);
            case RangeCatalogAction.EnrollHost:
                // Only a committed placement decision can grant capacity. A join request cannot self-assign resources.
                if (metadata.Budget?.Enroll(state, command.Host!, index) is not { } expanded)
                    return state;
                metadata = metadata with { Budget = expanded };
                break;
            case RangeCatalogAction.Policy:
                // The caller knows the policy it read, never the eventual log index.
                if (command.Policy is not { ValidSettings: true } desired || desired.Revision != metadata.Policy.Revision)
                    return state;
                metadata = metadata with { Policy = desired with { Revision = index } };
                break;
            case RangeCatalogAction.Drain:
                return Drain(state, command, index);
            case RangeCatalogAction.Retire:
                return RangeGroupLifecycle.Retire(state, command.Retirement!.Value, index);
            case RangeCatalogAction.Reserve:
            case RangeCatalogAction.Commit:
            case RangeCatalogAction.Abort:
            case RangeCatalogAction.Publish:
            case RangeCatalogAction.Release:
            default:
                return Transition(state, ranges, command, index, term);
        }

        var next = state with { Revision = index, Ranges = ranges with { Metadata = metadata } };
        next.Validate();
        return next;
    }

    internal static ulong Configuration(CatalogCheckpoint state, Guid group)
    {
        var placement = state.Groups?.FindPlacement(group);
        return placement?.Learner is { Promotion: null } ? 0 : placement?.EffectivePromotion?.ConfigurationIndex ?? placement?.Proof?.ConfigurationIndex ?? 0;
    }

    internal static bool Uses(CatalogCheckpoint state, Guid group, Guid? exceptPlan = null)
    {
        if (state.Ranges == null)
            return false;

        if (RangeGrantLedger.Uses(state.Ranges.Metadata, group))
            return true;

        if (state.Ranges.Metadata.Expansion is { } expansion && expansion.Plan != exceptPlan && expansion.Pins(state, group))
            return true;

        foreach (var overlay in state.Ranges.Metadata.Overlays)
        {
            if (overlay.Plan != exceptPlan && (overlay.Source == group || overlay.Target == group))
                return true;
        }

        foreach (var record in state.Ranges.Metadata.Decisions)
        {
            if (record.Released == 0 && record.Change.Plan != exceptPlan && (record.Change.Parents[0].Owner == group || record.Change.Destination.Owner == group))
                return true;
        }

        return false;
    }

    internal static void Validate(CatalogCheckpoint checkpoint)
    {
        if (checkpoint.Ranges is not { } ranges)
            return;

        var decisions = ranges.Metadata.Decisions;
        if (decisions.IsDefault)
            throw new InvalidDataException("Missing range decision ledger.");

        var attempts = new HashSet<Guid>();
        var reservations = new HashSet<Guid>();
        var active = new HashSet<Guid>();
        var proofs = new HashSet<(Guid Group, ulong Index)>();
        foreach (var record in decisions)
        {
            if (record?.Change is not { } change || !ValidShape(change) || !attempts.Add(change.Attempt) || record.Reservation == 0 || record.Reservation > checkpoint.Revision ||
                !ValidOrder(record, checkpoint.Revision) || !BindProofs(checkpoint, record, proofs))
                throw new InvalidDataException("Inconsistent range decision history.");

            if (change.IsSplitTransfer && ranges.Metadata.Expansion?.Plan != change.Plan)
                throw new InvalidDataException("A combined transfer requires its expansion plan.");

            var replaced = record.Published != 0 && change.Through == null;
            ValidateIdentities(record, ranges, reservations, replaced);

            if (record.Released != 0)
                continue;

            ValidateClaims(checkpoint, ranges, change, replaced, active);
        }

        RangeGrantLedger.Validate(checkpoint, attempts, proofs);
        RangeBatchLedger.Validate(ranges);
    }

    internal static void ValidateSuccessor(RangeCatalogState previous, RangeCatalogState next, ulong before, Guid cluster)
    {
        RangeGrantLedger.ValidateSuccessor(previous.Metadata, next.Metadata, before);
        ValidatePublications(previous, next, before, cluster);
        var old = previous.Metadata.Decisions;
        var current = next.Metadata.Decisions;
        if (old.Length > current.Length)
            throw new InvalidDataException("Lost catalog decisions.");

        for (var i = 0; i < current.Length; i++)
        {
            var item = current[i];
            if (i >= old.Length)
            {
                if (item.Reservation <= before)
                    throw new InvalidDataException("Backdated range reservation.");
                continue;
            }

            var prior = old[i];
            ValidateEvidence(prior, item, before);
        }
    }

    private static CatalogCheckpoint ApplyBudget(CatalogCheckpoint state, RangeCatalogState ranges, RangePlacementBudgetHost host, ulong index)
    {
        var current = ranges.Metadata.Budget;
        if (current?.Update(state, host, index) is not { } revised || ReferenceEquals(current, revised))
            return state;

        var next = state with { Revision = index, Ranges = ranges with { Metadata = ranges.Metadata with { Budget = revised } } };
        next.Validate();
        return next;
    }

    private static CatalogCheckpoint AssignReplica(CatalogCheckpoint state, RangeCatalogState ranges, RangeCatalogCommand command, ulong index)
    {
        var metadata = ranges.Metadata;
        if (ranges.Revision == 0 || state.Groups == null || state.Membership == null || metadata.Policy is not { ObserveOnly: false, Paused: false, Execution.Replica: true } ||
            metadata.Placement.Pending != null || metadata.Budget?.AllowsLearner(state, command.Learner!) != true)
            return state;
        var groups = state.Groups.AssignLearner(command.Learner!, state.Membership, index);
        return ReferenceEquals(groups, state.Groups) ? state : state with { Groups = groups, Revision = index };
    }

    private static bool BindProofs(CatalogCheckpoint state, RangeDecision decision, HashSet<(Guid Group, ulong Index)> proofs)
    {
        if (!decision.Change.IsTransfer && decision.Barrier is { } barrier)
        {
            var fence = new RangeGeometryRecord(state.ClusterId, decision.Change, decision.Reservation, RangeGeometryStep.Fence, barrier, barrier);
            try
            {
                if (!string.Equals(fence.FenceDigest(), decision.Digest, StringComparison.Ordinal))
                    return false;
            }
            catch (InvalidDataException)
            {
                return false;
            }
        }

        var source = decision.Change.Parents[0].Owner;
        var target = decision.Change.Destination.Owner;
        return Accept(source, decision.Change.SourceConfiguration, decision.Barrier) && Accept(source, decision.Change.SourceConfiguration, decision.Cleanup) &&
               Accept(target, decision.Change.TargetConfiguration, decision.Ready) && Accept(target, decision.Change.TargetConfiguration, decision.Applied);

        bool Accept(Guid group, ulong configuration, HandoffLogPosition? position)
        {
            if (position == null)
                return true;

            var placement = state.Groups?.FindPlacement(group);
            return placement?.Proof is { } proof && position.Value.Index > Math.Max(configuration, proof.CommitIndex) && position.Value.Term >= proof.Term &&
                   proofs.Add((group, position.Value.Index));
        }
    }

    private static CatalogCheckpoint Drain(CatalogCheckpoint state, RangeCatalogCommand command, ulong index)
    {
        var metadata = state.Ranges!.Metadata;
        return metadata.Placement.Pins(command.Group) || Uses(state, command.Group) || RangeGroupLifecycle.HoldsBootstrapShare(state, command.Group)
            ? state
            : RangeGroupLifecycle.Drain(state, command.Group, command.ExpectedRevision, index);
    }

    private static RangeRoute? Find(RangeCatalogState ranges, Guid id)
    {
        foreach (var route in ranges.Routes)
        {
            if (route.Id == id)
                return route;
        }

        return null;
    }

    private static bool FreshProofs(CatalogCheckpoint state, ImmutableArray<RangeDecision> records, RangeDecision updated)
    {
        var proofs = new HashSet<(Guid Group, ulong Index)>();
        foreach (var record in records)
        {
            if (record.Change.Attempt != updated.Change.Attempt && !BindProofs(state, record, proofs))
                return false;
        }

        return BindProofs(state, updated, proofs);
    }

    private static bool Ready(CatalogCheckpoint state, RangeChange change)
    {
        var source = change.Parents[0].Owner;
        var target = change.Destination.Owner;
        return !RangeGroupLifecycle.IsRetired(state, source) && !RangeGroupLifecycle.IsDraining(state, target) && Configuration(state, source) == change.SourceConfiguration &&
               Configuration(state, target) == change.TargetConfiguration;
    }

    private static CatalogCheckpoint Transition(CatalogCheckpoint state, RangeCatalogState ranges, RangeCatalogCommand command, ulong index, ulong term)
    {
        var change = command.Change!;
        if (!ValidShape(change) || !Ready(state, change))
            return state;

        var metadata = ranges.Metadata;
        var records = metadata.Decisions;
        if (!Transitions.TryFind(records, command.Action, change, out var found))
            return state;

        if (command.Action == RangeCatalogAction.Reserve)
        {
            if (!Transitions.CanReserve(state, change, found, index))
                return state;

            records = records.Add(new RangeDecision(change, index));
        }
        else
        {
            if (found < 0)
                return state;

            var updated = Transitions.Advance(state, command, records[found], index, term, ref metadata, ref ranges);
            if (updated == null || !ValidOrder(updated, index) || !FreshProofs(state, records, updated))
                return state;
            records = records.SetItem(found, updated);
        }

        metadata = metadata with { Decisions = records };
        if (command.Action == RangeCatalogAction.Release && metadata.Expansion is { Completed: 0 } expansion && change.Plan == expansion.Plan &&
            change is { IsTransfer: true, Through: null } && !records[found].Aborted &&
            RangeExpansionProgress.Resolve(state with { Ranges = ranges with { Metadata = metadata } }, expansion.Target, out _, out _) == RangeExpansionProgress.Step.Done)
            metadata = metadata with { Expansion = expansion with { Completed = index } };

        var next = state with { Revision = index, Ranges = ranges with { Metadata = metadata } };
        next.Validate();
        return next;
    }

    private static bool ValidOrder(RangeDecision item, ulong revision)
    {
        if (item.Decision == 0)
            return item == new RangeDecision(item.Change, item.Reservation);

        var invalid = item.DecisionTerm == 0 || (item.Published == 0 ? item.PublicationTerm != 0 : item.PublicationTerm < item.DecisionTerm) || item.Decision <= item.Reservation ||
                      item.Decision > revision || !Transitions.ValidRelease(item, revision);
        return !invalid && Transitions.ValidOutcome(item, revision);
    }

    private static bool ValidShape(RangeChange change) => change.Plan != Guid.Empty && change.Attempt != Guid.Empty && !change.Parents.IsDefaultOrEmpty &&
                                                          !change.Successors.IsDefaultOrEmpty && change.Parents.Length + change.Successors.Length <= 3 &&
                                                          change.SourceConfiguration != 0 && change.TargetConfiguration != 0 && RangeBatchLedger.ValidBounds(change);

    private static void ValidateClaims(CatalogCheckpoint checkpoint, RangeCatalogState ranges, RangeChange change, bool replaced, HashSet<Guid> active)
    {
        if (!Ready(checkpoint, change))
            throw new InvalidDataException("Pending change lost its configuration.");

        foreach (var route in replaced ? change.Successors : change.Parents)
        {
            if (!active.Add(route.Id) || Find(ranges, route.Id) != route)
                throw new InvalidDataException("Lost or conflicting catalog claim.");
        }
    }

    private static void ValidateEvidence(RangeDecision prior, RangeDecision item, ulong before)
    {
        if (!prior.Change.SameAs(item.Change) || prior.Reservation != item.Reservation || Transitions.DecisionChanged(prior, item, before) ||
            (prior.Published != 0
                ? prior.Published != item.Published || prior.PublicationTerm != item.PublicationTerm || prior.Applied != item.Applied
                : item.Published != 0 && item.Published <= before) ||
            (prior.Released != 0 ? prior.Released != item.Released || prior.Cleanup != item.Cleanup : item.Released != 0 && item.Released <= before))
            throw new InvalidDataException("Catalog transition rewrote committed evidence.");
    }

    private static void ValidateIdentities(RangeDecision record, RangeCatalogState ranges, HashSet<Guid> reservations, bool replaced)
    {
        var change = record.Change;
        if (replaced)
            Transitions.ValidateRetirement(record, ranges);

        foreach (var successor in change.Successors)
        {
            if (!reservations.Add(successor.Id))
                throw new InvalidDataException("A range identity was reserved twice.");
            if (replaced && !ranges.Metadata.Retired.Contains(successor.Id) && Find(ranges, successor.Id) != successor)
                throw new InvalidDataException("Published successor is neither current nor retired.");
            if (!replaced && (ranges.Metadata.Retired.Contains(successor.Id) || Find(ranges, successor.Id) != null))
                throw new InvalidDataException("A pending or aborted successor acquired authority.");
        }
    }

    private static void ValidatePublications(RangeCatalogState previous, RangeCatalogState next, ulong before, Guid cluster)
    {
        if (previous.Revision == 0)
            return;

        if (!RangeRouteMap.TryCreate(cluster, previous.Revision, previous.Routes.AsSpan(), out var map))
            throw new InvalidDataException("Invalid placement replay origin.");

        var retired = new HashSet<Guid>(previous.Metadata.Retired);
        var publications = new SortedDictionary<ulong, RangeChange>();
        foreach (var record in next.Metadata.Decisions)
        {
            if (record.Change.Through == null && record.Published > before && !publications.TryAdd(record.Published, record.Change))
                throw new InvalidDataException("Conflicting decisions at one catalog position.");
        }

        foreach (var (revision, change) in publications)
        {
            if (!RangeRouteMap.TryInstall(ref map, cluster, map.Revision, revision, change.Parents.AsSpan(), change.Successors.AsSpan(), change.IsSplitTransfer))
                throw new InvalidDataException("Committed publication does not match the previous owner.");
            foreach (var parent in change.Parents)
                _ = retired.Add(parent.Id);
        }

        if (map.Revision != next.Revision || map.Count != next.Routes.Length || !retired.SetEquals([.. next.Metadata.Retired]))
            throw new InvalidDataException("Range revision has no matching publications.");

        for (var i = 0; i < map.Count; i++)
        {
            if (map[i] != next.Routes[i])
                throw new InvalidDataException("Recovered routes differ from committed publications.");
        }
    }

    private static class Transitions
    {
        internal static RangeDecision? Advance(
            CatalogCheckpoint state,
            RangeCatalogCommand command,
            RangeDecision old,
            ulong index,
            ulong term,
            ref RangeCatalogMetadata metadata,
            ref RangeCatalogState ranges)
        {
            var change = command.Change!;
            RangeDecision updated;
            switch (command.Action)
            {
                case RangeCatalogAction.Abort when old.Decision == 0:
                    updated = old with { Decision = index, DecisionTerm = term, Aborted = true };
                    break;
                case RangeCatalogAction.Commit when old.Decision == 0:
                    if (!RangeBatchLedger.FollowsReleased(metadata, change, command.Barrier, command.Ready))
                        return null;
                    updated = old with { Decision = index, DecisionTerm = term, Barrier = command.Barrier, Ready = command.Ready, Digest = command.Digest };
                    break;
                case RangeCatalogAction.Publish when !old.Aborted && old.Decision == command.Decision && old.Published == 0:
                    updated = old with { Published = index, PublicationTerm = term, Applied = command.Applied };
                    if (change.Through != null)
                    {
                        metadata = metadata with { Overlays = metadata.Overlays.Add(RangeBatchLedger.Overlay(updated)) };
                        break;
                    }

                    if (!TryReplace(state, change, index, out var routes))
                        return null;
                    if (change.After != null)
                        metadata = metadata with { Overlays = metadata.Overlays.RemoveAll(item => item.Parent == change.Parents[0].Id) };
                    foreach (var parent in change.Parents)
                        metadata = metadata with { Retired = metadata.Retired.Add(parent.Id) };
                    ranges = ranges with { Revision = index, Routes = routes };
                    break;
                case RangeCatalogAction.Release when old.Decision == command.Decision && old.Released == 0 && (old.Aborted || old.Published != 0):
                    updated = old with { Released = index, Cleanup = command.Cleanup };
                    break;
                case RangeCatalogAction.Commit:
                case RangeCatalogAction.Publish:
                case RangeCatalogAction.Release:
                case RangeCatalogAction.Abort:
                case RangeCatalogAction.Initial:
                case RangeCatalogAction.Reserve:
                case RangeCatalogAction.Drain:
                case RangeCatalogAction.Retire:
                case RangeCatalogAction.Policy:
                case RangeCatalogAction.EnrollHost:
                case RangeCatalogAction.UpdateBudget:
                case RangeCatalogAction.Grant:
                case RangeCatalogAction.Expand:
                case RangeCatalogAction.AssignReplica:
                default:
                    return null;
            }

            return updated;
        }

        internal static bool CanReserve(CatalogCheckpoint state, RangeChange change, int found, ulong index)
        {
            var metadata = state.Ranges!.Metadata;
            var allowed = !change.IsSplitTransfer || (metadata.Expansion is { Completed: 0 } && change.After == null && change.Through == null);
            return allowed && metadata.Expansion?.CanReserve(state, change) != false && RangePlacementProgress.CanReserve(state, change) &&
                   !RangeGrantLedger.Uses(metadata, change.Parents[0].Owner) && !RangeGrantLedger.Uses(metadata, change.Destination.Owner) &&
                   RangeGrantLedger.Find(metadata, change.Attempt) == null && found < 0 && TryReplace(state, change, index, out _) &&
                   RangeBatchLedger.CanContinue(metadata, change) && (!change.IsTransfer || metadata.Budget is not { } budget ||
                                                                      budget.AllowsTransfer(state, change.Parents[0].Owner, change.Destination.Owner));
        }

        internal static bool DecisionChanged(RangeDecision prior, RangeDecision item, ulong before)
        {
            return prior.Decision == 0
                ? item.Decision != 0 && item.Decision <= before
                : prior.Decision != item.Decision || prior.DecisionTerm != item.DecisionTerm || prior.Aborted != item.Aborted || prior.Barrier != item.Barrier ||
                  prior.Ready != item.Ready || !string.Equals(prior.Digest, item.Digest, StringComparison.Ordinal);
        }

        internal static bool TryFind(ImmutableArray<RangeDecision> records, RangeCatalogAction action, RangeChange change, out int found)
        {
            found = -1;
            for (var i = 0; i < records.Length; i++)
            {
                var other = records[i];
                if (other.Change.Attempt == change.Attempt)
                {
                    if (!change.SameAs(other.Change))
                        return false;
                    found = i;
                }
                else if (action == RangeCatalogAction.Reserve && Conflicts(other, change))
                {
                    return false;
                }
            }

            return true;
        }

        internal static bool ValidOutcome(RangeDecision item, ulong revision) => item.Aborted
            ? item.Barrier == null && item.Ready == null && item.Digest == null && item is { Published: 0, Applied: null }
            : item.Barrier is { } barrier && barrier.IsValid() && item.Ready != null == item.Change.IsTransfer && item.Ready?.IsValid() != false && item.Digest is { Length: 64 } &&
              !item.Digest.AsSpan().ContainsAnyExcept("0123456789abcdef".AsSpan()) && ValidPublication(item, revision, barrier);

        internal static bool ValidPublication(RangeDecision item, ulong revision, HandoffLogPosition barrier) =>
            item.Published == 0 ? item.Applied == null && item.Released == 0 : ValidApplied(item, revision, barrier);

        internal static bool ValidRelease(RangeDecision item, ulong revision) =>
            item.Released == 0 ? item.Cleanup == null : item.Released <= revision && item.Released > item.Decision && item.Cleanup?.IsValid() == true;

        internal static void ValidateRetirement(RangeDecision record, RangeCatalogState ranges)
        {
            var change = record.Change;
            if (record.Published > ranges.Revision)
                throw new InvalidDataException("Published transition exceeds range revision.");
            foreach (var parent in change.Parents)
            {
                if (!ranges.Metadata.Retired.Contains(parent.Id))
                    throw new InvalidDataException("Published change retained an old parent.");
            }
        }

        private static bool Conflicts(RangeDecision other, RangeChange change)
        {
            foreach (var successor in change.Successors)
            {
                if (Contains(other.Change.Successors, successor.Id))
                    return true;
            }

            if (other.Released == 0)
            {
                foreach (var parent in change.Parents)
                {
                    if (Contains(other.Change.Parents, parent.Id) || Contains(other.Change.Successors, parent.Id))
                        return true;
                }
            }

            return false;
        }

        private static bool Contains(ImmutableArray<RangeRoute> routes, Guid id)
        {
            foreach (var route in routes)
            {
                if (route.Id == id)
                    return true;
            }

            return false;
        }

        private static bool TryReplace(CatalogCheckpoint state, RangeChange change, ulong index, out ImmutableArray<RangeRoute> result)
        {
            result = default;
            var ranges = state.Ranges!;
            foreach (var candidate in change.Successors)
            {
                if (ranges.Metadata.Retired.Contains(candidate.Id))
                    return false;
            }

            if (!RangeRouteMap.TryCreate(state.ClusterId, ranges.Revision, ranges.Routes.AsSpan(), out var map) || !RangeRouteMap.TryInstall(
                    ref map,
                    state.ClusterId,
                    ranges.Revision,
                    index,
                    change.Parents.AsSpan(),
                    change.Successors.AsSpan(),
                    change.IsSplitTransfer))
                return false;

            var builder = ImmutableArray.CreateBuilder<RangeRoute>(map.Count);
            for (var i = 0; i < map.Count; i++)
                builder.Add(map[i]);
            result = builder.MoveToImmutable();
            return true;
        }

        private static bool ValidApplied(RangeDecision item, ulong revision, HandoffLogPosition barrier)
        {
            return item.Published > item.Decision && item.Published <= revision && item.Applied is { } applied && applied.Follows(item.Ready ?? barrier) &&
                   (item.Released == 0 || (item.Released > item.Published && item.Cleanup!.Value.Follows(item.Change.IsTransfer ? barrier : applied)));
        }
    }
}
