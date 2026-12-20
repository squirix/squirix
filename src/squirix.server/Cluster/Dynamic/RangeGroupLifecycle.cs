using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.IO;
using Squirix.Server.Runtime.Contracts;

namespace Squirix.Server.Cluster.Dynamic;

/// <summary>Applied data-group barrier attesting to local dependencies at one catalog cut.</summary>
internal readonly record struct RangeGroupLifecycleProof(
    Guid Cluster, Guid Group, ulong Revision, ulong Configuration, ulong BarrierIndex, ulong BarrierTerm, int Pending, int RetainedProofs);

/// <summary>Permanent drainage intent and optional terminal group identity. Placement history remains for replay.</summary>
internal readonly record struct RangeGroupLifecycle(
    Guid Group, ulong ExpectedRevision, ulong DrainRevision, ulong RetiredRevision, RangeGroupLifecycleProof? Proof)
{
    internal static bool IsDraining(CatalogCheckpoint state, Guid group) => Find(state, group) != null;

    internal static bool IsRetired(CatalogCheckpoint state, Guid group) => Find(state, group)?.Proof != null;

    // Each positive bootstrap share backs even namespaces that have never had a write.
    // A group with this obligation cannot be drained on an empty materialized inventory.
    internal static bool HoldsBootstrapShare(CatalogCheckpoint state, Guid group) =>
        state.Ranges?.Metadata.NamespaceQuota is { } quota && quota.Initial(state.ClusterId, group) > 0;

    internal static CatalogCheckpoint Drain(CatalogCheckpoint state, Guid group, ulong expectedRevision, ulong index)
    {
        if (Find(state, group) is { } existing && existing.ExpectedRevision == expectedRevision && existing.DrainRevision == index)
            return state;

        if (state.Ranges == null || state.Revision != expectedRevision || index <= expectedRevision ||
            state.Ranges.Metadata.Placement.Pins(group) ||
            HoldsBootstrapShare(state, group) || IsDraining(state, group) || RangeDecisionLedger.Uses(state, group))
            throw new InvalidDataException("Stale or conflicting group drain.");

        var intent = new RangeGroupLifecycle(group, expectedRevision, index, 0, null);
        return Install(state, index, state.Ranges.Metadata.Lifecycle.Add(intent));
    }

    internal static CatalogCheckpoint Retire(CatalogCheckpoint state, RangeGroupLifecycleProof proof, ulong index)
    {
        var existing = Find(state, proof.Group) ?? throw new InvalidDataException("Group retirement requires a committed drain.");
        if (existing.Proof == proof && existing.RetiredRevision == index)
            return state;

        if (existing.Proof != null || state.Revision != proof.Revision || index <= state.Revision)
            throw new InvalidDataException("Stale or conflicting group retirement.");

        var retired = existing with { RetiredRevision = index, Proof = proof };
        return Install(state, index, state.Ranges!.Metadata.Lifecycle.Replace(existing, retired));
    }

    internal static void Validate(CatalogCheckpoint state)
    {
        if (state.Ranges == null)
            return;

        var records = state.Ranges.Metadata.Lifecycle;
        if (records.IsDefault)
            throw new InvalidDataException("Missing lifecycle records.");

        var groups = new HashSet<Guid>();
        foreach (var record in records)
        {
            var placement = state.Groups?.FindPlacement(record.Group);
            if (HoldsBootstrapShare(state, record.Group) || record.Group == Guid.AllBitsSet || !groups.Add(record.Group) || placement?.Proof == null || placement.ReadyRevision > record.ExpectedRevision ||
                record.ExpectedRevision >= record.DrainRevision || record.DrainRevision > state.Revision ||
                placement.Learner is { Promotion: null } || placement.Learner?.PromotionRevision > record.ExpectedRevision)
                throw new InvalidDataException("Invalid group drain or conflicting membership.");

            if (record.Proof is not { } proof)
            {
                if (record.RetiredRevision != 0)
                    throw new InvalidDataException("Retirement requires a committed proof.");

                continue;
            }

            var final = placement.EffectivePromotion;
            var configuration = final?.ConfigurationIndex ?? placement.Proof.ConfigurationIndex;
            if (proof.Cluster != state.ClusterId || proof.Group != record.Group || proof.Revision < record.DrainRevision ||
                proof.Revision >= record.RetiredRevision || record.RetiredRevision > state.Revision ||
                proof.Configuration != configuration || proof.BarrierIndex <= Math.Max(configuration, placement.Proof.CommitIndex) ||
                proof.BarrierTerm < (final?.ConfigurationTerm ?? placement.Proof.Term) || proof.Pending != 0 ||
                proof.RetainedProofs != 0 || Referenced(state, record.Group) || !FollowsHistory(state.Ranges.Metadata, proof))
                throw new InvalidDataException("Group retirement has stale or incomplete zero-reference evidence.");
        }
    }

    private static bool FollowsHistory(RangeCatalogMetadata metadata, RangeGroupLifecycleProof proof)
    {
        var barrier = new HandoffLogPosition(proof.BarrierIndex, proof.BarrierTerm);
        foreach (var item in metadata.Decisions)
        {
            // Catalog revisions and the two participants' log positions are independent clocks.
            bool source = item.Change.Parents[0].Owner == proof.Group;
            bool target = item.Change.Successors[0].Owner == proof.Group;
            if ((source || target) && (item.Released == 0 || item.Released > proof.Revision))
                return false;
            if (source && (!After(item.Barrier) || !After(item.Cleanup)))
                return false;
            if (target && (!After(item.Ready) || !After(item.Applied)))
                return false;
        }

        foreach (var grant in metadata.GrantDecisions)
        {
            bool donor = grant.Intent.Donor == proof.Group;
            if (!donor && grant.Intent.Recipient != proof.Group)
                continue;
            if (grant.ClosedAt == 0 || grant.ClosedAt > proof.Revision ||
                (donor ? !After(grant.Released) : !After(grant.Credit)))
                return false;
        }

        foreach (var capacity in metadata.Capacity)
        {
            foreach (var terminal in capacity.Terminals)
            {
                var transfer = terminal.Reservation;
                if (transfer.Source != proof.Group && transfer.Target != proof.Group)
                    continue;

                var credited = terminal.Refunded ? transfer.Source : transfer.Target;
                if (terminal.Revision > proof.Revision ||
                    (transfer.Source == proof.Group && transfer.DebitIndex >= barrier.Index) ||
                    (credited == proof.Group && terminal.AppliedIndex >= barrier.Index))
                    return false;
            }
        }

        return true;

        bool After(HandoffLogPosition? position) => position == null || barrier.Follows(position.Value);
    }

    internal static void ValidateSuccessor(CatalogCheckpoint previous, CatalogCheckpoint next)
    {
        if (previous.Ranges == null || next.Ranges == null)
            return;

        Validate(next);
        foreach (var old in previous.Ranges.Metadata.Lifecycle)
        {
            var current = Find(next, old.Group) ?? throw new InvalidDataException("Group drain or tombstone disappeared.");
            if (old == current)
                continue;

            if (old.Proof != null || current.ExpectedRevision != old.ExpectedRevision || current.DrainRevision != old.DrainRevision ||
                current.Proof is not { } proof || proof.Revision < previous.Revision ||
                (proof.Revision == previous.Revision && Referenced(previous, old.Group)))
                throw new InvalidDataException("Group lifecycle history changed.");
        }

        foreach (var added in next.Ranges.Metadata.Lifecycle)
        {
            if (added.ExpectedRevision < previous.Revision && !IsDraining(previous, added.Group))
                throw new InvalidDataException("Group drain was backdated.");
        }
    }

    private static CatalogCheckpoint Install(CatalogCheckpoint state, ulong index, ImmutableArray<RangeGroupLifecycle> records)
    {
        var ranges = state.Ranges!;
        var next = state with
        {
            Revision = index,
            Ranges = ranges with { Metadata = ranges.Metadata with { Lifecycle = records } },
        };
        next.Validate();
        state.ValidateSuccessor(next);
        return next;
    }

    private static RangeGroupLifecycle? Find(CatalogCheckpoint state, Guid group)
    {
        if (state.Ranges != null)
        {
            foreach (var item in state.Ranges.Metadata.Lifecycle)
            {
                if (item.Group == group)
                    return item;
            }
        }

        return null;
    }

    internal static bool Referenced(CatalogCheckpoint state, Guid group)
    {
        if (HoldsBootstrapShare(state, group) || state.Ranges?.Metadata.Placement.Pins(group) == true)
            return true;

        var ranges = state.Ranges!;
        foreach (var route in ranges.Routes)
        {
            if (route.Owner == group)
                return true;
        }

        foreach (var overlay in ranges.Metadata.Overlays)
        {
            if (overlay.Source == group || overlay.Target == group)
                return true;
        }

        foreach (var capacity in ranges.Metadata.Capacity)
        {
            foreach (var grant in capacity.Grants)
            {
                if (grant.Group == group && (grant.Available != 0 || grant.Used != 0))
                    return true;
            }

            foreach (var reservation in capacity.Reservations)
            {
                if (reservation.Source == group || reservation.Target == group)
                    return true;
            }
        }

        return RangeDecisionLedger.Uses(state, group);
    }
}
