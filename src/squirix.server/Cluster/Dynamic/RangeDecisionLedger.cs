using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.IO;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Transport.Wire;

namespace Squirix.Server.Cluster.Dynamic;

/// <summary>Pure committed catalog reducer. A failed compare-and-set consumes no placement or ownership rights.</summary>
internal static class RangeDecisionLedger
{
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
            if (record.Released == 0 && record.Change.Plan != exceptPlan &&
                (record.Change.Parents[0].Owner == group || record.Change.Successors[0].Owner == group))
                return true;
        }

        return false;
    }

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
                if (ranges.Revision == 0 || state.Groups == null || state.Membership == null ||
                    metadata.Policy is not { ObserveOnly: false, Paused: false, Execution.Replica: true } ||
                    metadata.Placement.Pending != null || metadata.Budget?.AllowsLearner(state, command.Learner!) != true)
                    return state;
                var groups = state.Groups.AssignLearner(command.Learner!, state.Membership, index);
                return ReferenceEquals(groups, state.Groups) ? state : state with { Groups = groups, Revision = index };
            case RangeCatalogAction.Expand:
                if (RangeExpansion.Begin(state, command.Group, index) is not { } expansion)
                    return state;
                metadata = metadata with { Expansion = expansion };
                break;
            case RangeCatalogAction.Grant:
                return RangeGrantLedger.Apply(state, command, new(index, term));
            case RangeCatalogAction.Initial:
                if (ranges.Revision != 0)
                    return state;
                var initial = RangeInitialPlacement.Create(state, index, command.Owners, command.Ids);
                return state with { Revision = index, Ranges = ranges with { Revision = index, Routes = initial } };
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
                if (metadata.Placement.Pins(command.Group) || Uses(state, command.Group) || RangeGroupLifecycle.HoldsBootstrapShare(state, command.Group))
                    return state;
                return RangeGroupLifecycle.Drain(state, command.Group, command.ExpectedRevision, index);
            case RangeCatalogAction.Retire:
                return RangeGroupLifecycle.Retire(state, command.Retirement!.Value, index);
            default:
                return Transition(state, ranges, command, index, term);
        }

        var next = state with { Revision = index, Ranges = ranges with { Metadata = metadata } };
        next.Validate();
        return next;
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
            if (record?.Change is not { } change || !ValidShape(change) || !attempts.Add(change.Attempt) ||
                record.Reservation == 0 || record.Reservation > checkpoint.Revision ||
                !ValidOrder(record, checkpoint.Revision) || !BindProofs(checkpoint, record, proofs))
                throw new InvalidDataException("Inconsistent range decision history.");

            bool replaced = record.Published != 0 && change.Through == null;
            if (replaced)
            {
                if (record.Published > ranges.Revision)
                    throw new InvalidDataException("Published transition exceeds range revision.");
                foreach (var parent in change.Parents)
                {
                    if (!ranges.Metadata.Retired.Contains(parent.Id))
                        throw new InvalidDataException("Published change retained an old parent.");
                }
            }

            foreach (var successor in change.Successors)
            {
                if (!reservations.Add(successor.Id))
                    throw new InvalidDataException("A range identity was reserved twice.");
                if (replaced && !ranges.Metadata.Retired.Contains(successor.Id) && Find(ranges, successor.Id) != successor)
                    throw new InvalidDataException("Published successor is neither current nor retired.");
                if (!replaced && (ranges.Metadata.Retired.Contains(successor.Id) || Find(ranges, successor.Id) != null))
                    throw new InvalidDataException("A pending or aborted successor acquired authority.");
            }

            if (record.Released != 0)
                continue;

            if (!Ready(checkpoint, change))
                throw new InvalidDataException("Pending change lost its configuration.");

            var held = replaced ? change.Successors : change.Parents;
            foreach (var route in held)
            {
                if (!active.Add(route.Id) || Find(ranges, route.Id) != route)
                    throw new InvalidDataException("Lost or conflicting catalog claim.");
            }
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

        for (int i = 0; i < current.Length; i++)
        {
            var item = current[i];
            if (i >= old.Length)
            {
                if (item.Reservation <= before)
                    throw new InvalidDataException("Backdated range reservation.");
                continue;
            }

            var prior = old[i];
            if (!prior.Change.SameAs(item.Change) || prior.Reservation != item.Reservation ||
                (prior.Decision != 0 ? prior.Decision != item.Decision || prior.DecisionTerm != item.DecisionTerm || prior.Aborted != item.Aborted || prior.Barrier != item.Barrier ||
                    prior.Ready != item.Ready || prior.Digest != item.Digest : item.Decision != 0 && item.Decision <= before) ||
                (prior.Published != 0 ? prior.Published != item.Published || prior.PublicationTerm != item.PublicationTerm || prior.Applied != item.Applied : item.Published != 0 && item.Published <= before) ||
                (prior.Released != 0 ? prior.Released != item.Released || prior.Cleanup != item.Cleanup : item.Released != 0 && item.Released <= before))
                throw new InvalidDataException("Catalog transition rewrote committed evidence.");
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
            if (!RangeRouteMap.TryInstall(ref map, cluster, map.Revision, revision, change.Parents.AsSpan(), change.Successors.AsSpan()))
                throw new InvalidDataException("Committed publication does not match the previous owner.");
            foreach (var parent in change.Parents)
                _ = retired.Add(parent.Id);
        }

        if (map.Revision != next.Revision || map.Count != next.Routes.Length || !retired.SetEquals(next.Metadata.Retired))
            throw new InvalidDataException("Range revision has no matching publications.");

        for (int i = 0; i < map.Count; i++)
        {
            if (map[i] != next.Routes[i])
                throw new InvalidDataException("Recovered routes differ from committed publications.");
        }
    }

    private static CatalogCheckpoint Transition(CatalogCheckpoint state, RangeCatalogState ranges, RangeCatalogCommand command, ulong index, ulong term)
    {
        var change = command.Change!;
        if (!ValidShape(change) || !Ready(state, change))
            return state;

        var metadata = ranges.Metadata;
        var records = metadata.Decisions;
        int found = -1;
        for (int i = 0; i < records.Length; i++)
        {
            var other = records[i];
            if (other.Change.Attempt == change.Attempt)
            {
                if (!change.SameAs(other.Change))
                    return state;
                found = i;
            }
            else if (command.Action == RangeCatalogAction.Reserve)
            {
                foreach (var successor in change.Successors)
                {
                    if (Contains(other.Change.Successors, successor.Id))
                        return state;
                }

                if (other.Released == 0)
                {
                    foreach (var parent in change.Parents)
                    {
                        if (Contains(other.Change.Parents, parent.Id) || Contains(other.Change.Successors, parent.Id))
                            return state;
                    }
                }
            }
        }

        if (command.Action == RangeCatalogAction.Reserve)
        {
            if (metadata.Expansion?.CanReserve(state, change) == false || !RangePlacementProgress.CanReserve(state, change) ||
                RangeGrantLedger.Uses(metadata, change.Parents[0].Owner) || RangeGrantLedger.Uses(metadata, change.Successors[0].Owner) ||
                RangeGrantLedger.Find(metadata, change.Attempt) != null)
                return state;

            if (found >= 0 || !TryReplace(state, change, index, out _))
                return state;
            if (!RangeBatchLedger.CanContinue(metadata, change) ||
                (change.IsTransfer && metadata.Budget is { } budget &&
                    !budget.AllowsTransfer(state, change.Parents[0].Owner, change.Successors[0].Owner)))
                return state;

            records = records.Add(new RangeDecision(change, index));
        }
        else
        {
            if (found < 0)
                return state;

            var old = records[found];
            RangeDecision updated;
            switch (command.Action)
            {
                case RangeCatalogAction.Abort when old.Decision == 0:
                    updated = old with { Decision = index, DecisionTerm = term, Aborted = true };
                    break;
                case RangeCatalogAction.Commit when old.Decision == 0:
                    if (!RangeBatchLedger.FollowsReleased(metadata, change, command.Barrier, command.Ready))
                        return state;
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
                        return state;
                    if (change.After != null)
                        metadata = metadata with { Overlays = metadata.Overlays.RemoveAll(item => item.Parent == change.Parents[0].Id) };
                    foreach (var parent in change.Parents)
                        metadata = metadata with { Retired = metadata.Retired.Add(parent.Id) };
                    ranges = ranges with { Revision = index, Routes = routes };
                    break;
                case RangeCatalogAction.Release when old.Decision == command.Decision && old.Released == 0 && (old.Aborted || old.Published != 0):
                    updated = old with { Released = index, Cleanup = command.Cleanup };
                    break;
                default:
                    return state;
            }

            if (!ValidOrder(updated, index) || !FreshProofs(state, records, updated))
                return state;
            records = records.SetItem(found, updated);
        }

        metadata = metadata with { Decisions = records };
        if (command.Action == RangeCatalogAction.Release && metadata.Expansion is { Completed: 0 } expansion &&
            change.Plan == expansion.Plan && change.IsTransfer && change.Through == null && !records[found].Aborted &&
            RangeExpansionProgress.Resolve(state, expansion.Target, out _, out _) == RangeExpansionProgress.Step.Done)
            metadata = metadata with { Expansion = expansion with { Completed = index } };

        var next = state with { Revision = index, Ranges = ranges with { Metadata = metadata } };
        next.Validate();
        return next;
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

    private static bool BindProofs(CatalogCheckpoint state, RangeDecision decision, HashSet<(Guid Group, ulong Index)> proofs)
    {
        if (!decision.Change.IsTransfer && decision.Barrier is { } barrier)
        {
            var fence = new RangeGeometryRecord(state.ClusterId, decision.Change, decision.Reservation, RangeGeometryStep.Fence, barrier, barrier);
            try
            {
                if (fence.FenceDigest() != decision.Digest)
                    return false;
            }
            catch (InvalidDataException)
            {
                return false;
            }
        }

        Guid source = decision.Change.Parents[0].Owner;
        Guid target = decision.Change.Successors[0].Owner;
        return Accept(source, decision.Change.SourceConfiguration, decision.Barrier) &&
               Accept(source, decision.Change.SourceConfiguration, decision.Cleanup) &&
               Accept(target, decision.Change.TargetConfiguration, decision.Ready) &&
               Accept(target, decision.Change.TargetConfiguration, decision.Applied);

        bool Accept(Guid group, ulong configuration, HandoffLogPosition? position)
        {
            if (position == null)
                return true;

            var placement = state.Groups?.FindPlacement(group);
            return placement?.Proof is { } proof && position.Value.Index > Math.Max(configuration, proof.CommitIndex) &&
                   position.Value.Term >= proof.Term && proofs.Add((group, position.Value.Index));
        }
    }

    private static bool ValidOrder(RangeDecision item, ulong revision)
    {
        if (item.Decision == 0)
            return item == new RangeDecision(item.Change, item.Reservation);

        if (item.DecisionTerm == 0 || (item.Published == 0 ? item.PublicationTerm != 0 : item.PublicationTerm < item.DecisionTerm) ||
            item.Decision <= item.Reservation || item.Decision > revision ||
            (item.Released == 0 ? item.Cleanup != null : item.Released > revision || item.Released <= item.Decision ||
                item.Cleanup == null || !item.Cleanup.Value.IsValid()))
            return false;

        if (item.Aborted)
            return item.Barrier == null && item.Ready == null && item.Digest == null && item.Published == 0 && item.Applied == null;

        if (item.Barrier is not { } barrier || !barrier.IsValid() || item.Ready.HasValue != item.Change.IsTransfer ||
            item.Ready is { } ready && !ready.IsValid() || item.Digest is not { Length: 64 } ||
            item.Digest.AsSpan().ContainsAnyExcept("0123456789abcdef".AsSpan()))
            return false;

        return item.Published == 0 ? item.Applied == null && item.Released == 0 :
            item.Published > item.Decision && item.Published <= revision && item.Applied is { } applied &&
            applied.Follows(item.Ready ?? barrier) &&
            (item.Released == 0 || item.Released > item.Published && item.Cleanup!.Value.Follows(item.Change.IsTransfer ? barrier : applied));
    }

    private static bool ValidShape(RangeChange change) =>
        change.Plan != Guid.Empty && change.Attempt != Guid.Empty && !change.Parents.IsDefaultOrEmpty &&
        !change.Successors.IsDefaultOrEmpty && change.Parents.Length + change.Successors.Length <= 3 &&
        change.SourceConfiguration != 0 && change.TargetConfiguration != 0 && RangeBatchLedger.ValidBounds(change);

    private static bool Ready(CatalogCheckpoint state, RangeChange change)
    {
        var source = change.Parents[0].Owner;
        var target = change.Successors[0].Owner;
        return !RangeGroupLifecycle.IsRetired(state, source) && !RangeGroupLifecycle.IsDraining(state, target) &&
               Configuration(state, source) == change.SourceConfiguration && Configuration(state, target) == change.TargetConfiguration;
    }

    internal static ulong Configuration(CatalogCheckpoint state, Guid group)
    {
        var placement = state.Groups?.FindPlacement(group);
        return placement?.Learner is { Promotion: null } ? 0 :
            placement?.EffectivePromotion?.ConfigurationIndex ?? placement?.Proof?.ConfigurationIndex ?? 0;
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

        if (!RangeRouteMap.TryCreate(state.ClusterId, ranges.Revision, ranges.Routes.AsSpan(), out var map) ||
            !RangeRouteMap.TryInstall(ref map, state.ClusterId, ranges.Revision, index, change.Parents.AsSpan(), change.Successors.AsSpan()))
            return false;

        var builder = ImmutableArray.CreateBuilder<RangeRoute>(map.Count);
        for (int i = 0; i < map.Count; i++)
            builder.Add(map[i]);
        result = builder.MoveToImmutable();
        return true;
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

    private static RangeRoute? Find(RangeCatalogState ranges, Guid id)
    {
        foreach (var route in ranges.Routes)
        {
            if (route.Id == id)
                return route;
        }

        return null;
    }
}
