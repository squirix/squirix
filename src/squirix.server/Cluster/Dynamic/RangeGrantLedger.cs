using System;
using System.Collections.Generic;
using System.IO;
using Squirix.Server.Core;
using Squirix.Server.Runtime.Contracts;

namespace Squirix.Server.Cluster.Dynamic;

/// <summary>Serializes unused grant transfers against placement and votes, without polling on ordinary writes.</summary>
internal static class RangeGrantLedger
{
    internal static bool Valid(RangeGrantIntent intent)
    {
        return ValidId(intent.Attempt) && ValidId(intent.Donor) && ValidId(intent.Recipient) &&
            intent.Donor != intent.Recipient && intent.Units > 0 &&
            intent.DonorConfiguration is > 0 and < ulong.MaxValue && intent.RecipientConfiguration is > 0 and < ulong.MaxValue &&
            intent.DonorRevision < int.MaxValue && intent.RecipientRevision < int.MaxValue &&
            ServerCacheName.TryParsePublic(intent.Cache, out var canonical) && canonical == intent.Cache;

        static bool ValidId(Guid id) => id != Guid.Empty && id != Guid.AllBitsSet;
    }

    internal static RangeCatalogCommand? Propose(
        CatalogCheckpoint state, string cache, Guid donor, Guid recipient, int units, Guid attempt)
    {
        if (state.Ranges is not { Revision: > 0 } ranges ||
            ranges.Metadata.NamespaceQuota is not { Limit: > 0 } quota || units > quota.Limit ||
            ranges.Metadata.Placement.Pins(donor) || ranges.Metadata.Placement.Pins(recipient) ||
            RangeDecisionLedger.Uses(state, donor) || RangeDecisionLedger.Uses(state, recipient) ||
            Find(ranges.Metadata, attempt) != null)
            return null;

        var intent = new RangeGrantIntent(attempt, cache, donor, recipient, units,
            RangeDecisionLedger.Configuration(state, donor), RangeDecisionLedger.Configuration(state, recipient),
            Revision(ranges.Metadata, cache, donor), Revision(ranges.Metadata, cache, recipient));
        if (!Valid(intent) || !Eligible(state, intent))
            return null;

        foreach (var change in ranges.Metadata.Decisions)
            if (change.Change.Attempt == attempt)
                return null;

        return new RangeCatalogCommand(RangeCatalogAction.Grant, state.Revision, Grant: intent);
    }

    internal static bool Uses(RangeCatalogMetadata metadata, Guid group)
    {
        foreach (var proof in metadata.GrantDecisions)
            if (proof.Released == null && (proof.Intent.Donor == group || proof.Intent.Recipient == group))
                return true;
        return false;
    }

    internal static RangeGrantDecision? Find(RangeCatalogMetadata metadata, Guid attempt)
    {
        foreach (var proof in metadata.GrantDecisions)
            if (proof.Intent.Attempt == attempt)
                return proof;
        return null;
    }

    internal static ulong Revision(RangeCatalogMetadata metadata, string cache, Guid group)
    {
        ulong revision = 0;
        foreach (var proof in metadata.GrantDecisions)
        {
            if (proof.Intent.Cache == cache && (proof.Intent.Donor == group ||
                (proof.Intent.Recipient == group && proof.Credit != null)))
                revision++;
        }

        return revision;
    }

    private static bool Eligible(CatalogCheckpoint state, RangeGrantIntent intent) =>
        !RangeGroupLifecycle.IsRetired(state, intent.Donor) && !RangeGroupLifecycle.IsDraining(state, intent.Recipient) &&
        RangeDecisionLedger.Configuration(state, intent.Donor) == intent.DonorConfiguration &&
        RangeDecisionLedger.Configuration(state, intent.Recipient) == intent.RecipientConfiguration;

    internal static CatalogCheckpoint Apply(CatalogCheckpoint state, RangeCatalogCommand command, HandoffLogPosition position)
    {
        var ranges = state.Ranges!;
        var metadata = ranges.Metadata;
        var intent = command.Grant!;
        if (ranges.Revision == 0 || !Eligible(state, intent) || metadata.NamespaceQuota is not { Limit: > 0 } quota ||
            quota.Limit < intent.Units)
            return state;

        var records = metadata.GrantDecisions;
        var prior = Find(metadata, intent.Attempt);
        if (command.Result is not { } result)
        {
            if (prior != null || metadata.Placement.Pins(intent.Donor) || metadata.Placement.Pins(intent.Recipient) ||
                RangeDecisionLedger.Uses(state, intent.Donor) || RangeDecisionLedger.Uses(state, intent.Recipient) ||
                Revision(metadata, intent.Cache, intent.Donor) != intent.DonorRevision ||
                Revision(metadata, intent.Cache, intent.Recipient) != intent.RecipientRevision)
                return state;
            foreach (var change in metadata.Decisions)
                if (change.Change.Attempt == intent.Attempt)
                    return state;
            records = records.Add(new(intent, position));
        }
        else
        {
            if (prior == null || prior.Intent != intent || prior.Released != null || prior.NextGroup != result.Group ||
                !position.Follows(prior.Decision ?? prior.Reservation))
                return state;
            RangeGrantDecision next;
            if (prior.Decision == null)
                next = prior with { Decision = position, Aborted = result.Refused, DonorResult = result.Position };
            else if (!prior.Aborted && prior.Credit == null && !result.Refused)
                next = prior with { Credit = result.Position, CreditedAt = position.Index };
            else if ((prior.Aborted || prior.Credit != null) && result.Refused == prior.Aborted &&
                result.Position.Follows(prior.DonorResult!.Value))
                next = prior with { Released = result.Position, ClosedAt = position.Index };
            else
                return state;

            records = records.SetItem(records.IndexOf(prior), next);
        }

        var updated = state with
        {
            Revision = position.Index,
            Ranges = ranges with { Metadata = metadata with { GrantDecisions = records } },
        };
        try
        {
            updated.Validate();
            return updated;
        }
        catch (InvalidDataException)
        {
            // An obsolete proof cannot replace or free a committed reservation.
            return state;
        }
    }

    internal static void Validate(CatalogCheckpoint state, HashSet<Guid> attempts, HashSet<(Guid Group, ulong Index)> proofs)
    {
        var metadata = state.Ranges!.Metadata;
        if (metadata.GrantDecisions.IsDefault)
            throw Invalid();
        var revisions = new Dictionary<(string, Guid), ulong>();
        var occupiedUntil = new Dictionary<Guid, ulong>();
        var lastPosition = new Dictionary<Guid, HandoffLogPosition>();
        ulong last = 0;
        foreach (var proof in metadata.GrantDecisions)
        {
            if (proof?.Intent is not { } intent || !Valid(intent) || !attempts.Add(intent.Attempt) ||
                metadata.NamespaceQuota is not { Limit: > 0 } quota || intent.Units > quota.Limit ||
                !proof.Reservation.IsValid() || proof.Reservation.Index <= last || proof.Reservation.Index > state.Revision ||
                proof.Reservation.Index <= occupiedUntil.GetValueOrDefault(intent.Donor) ||
                proof.Reservation.Index <= occupiedUntil.GetValueOrDefault(intent.Recipient) ||
                intent.DonorRevision != revisions.GetValueOrDefault((intent.Cache, intent.Donor)) ||
                intent.RecipientRevision != revisions.GetValueOrDefault((intent.Cache, intent.Recipient)))
                throw Invalid();

            last = proof.Reservation.Index;
            var end = proof.Released == null ? ulong.MaxValue : proof.ClosedAt;
            occupiedUntil[intent.Donor] = end;
            occupiedUntil[intent.Recipient] = end;
            revisions[(intent.Cache, intent.Donor)] = intent.DonorRevision + 1;
            if (proof.Credit != null)
                revisions[(intent.Cache, intent.Recipient)] = intent.RecipientRevision + 1;

            if ((proof.Decision == null) != (proof.DonorResult == null) ||
                (proof.Decision == null && (proof.Aborted || proof.Credit != null || proof.Released != null)) ||
                (proof.Decision is { } decision && (!decision.Follows(proof.Reservation) || decision.Index > state.Revision)) ||
                (proof.Aborted && proof.Credit != null) || (proof.Credit == null) != (proof.CreditedAt == 0) ||
                (proof.Credit != null && (proof.CreditedAt <= proof.Decision!.Value.Index || proof.CreditedAt > state.Revision)) ||
                (proof.Released == null) != (proof.ClosedAt == 0) ||
                (proof.Released == null && !Eligible(state, intent)) ||
                (proof.Released != null && ((!proof.Aborted && proof.Credit == null) || proof.ClosedAt > state.Revision ||
                    proof.ClosedAt <= Math.Max(proof.Decision!.Value.Index, proof.CreditedAt))))
                throw Invalid();

            foreach (var change in metadata.Decisions)
            {
                if (change.Reservation > end || (change.Released != 0 && change.Released < proof.Reservation.Index))
                    continue;

                var source = change.Change.Parents[0].Owner;
                var target = change.Change.Successors[0].Owner;
                if (source == intent.Donor || target == intent.Donor || source == intent.Recipient || target == intent.Recipient)
                    throw Invalid();
            }

            Check(intent.Donor, intent.DonorConfiguration, proof.DonorResult);
            Check(intent.Recipient, intent.RecipientConfiguration, proof.Credit);
            Check(intent.Donor, intent.DonorConfiguration, proof.Released);
        }

        void Check(Guid group, ulong configuration, HandoffLogPosition? result)
        {
            if (state.Groups?.FindPlacement(group)?.Proof is not { } initial)
                throw Invalid();
            if (result is not { } item)
                return;
            if (item.Index <= Math.Max(configuration, initial.CommitIndex) || item.Term < initial.Term ||
                !proofs.Add((group, item.Index)) ||
                (lastPosition.TryGetValue(group, out var previous) && !item.Follows(previous)))
                throw Invalid();
            lastPosition[group] = item;
        }
    }

    internal static void ValidateSuccessor(RangeCatalogMetadata previous, RangeCatalogMetadata next, ulong before)
    {
        if (previous.GrantDecisions.Length > next.GrantDecisions.Length)
            throw Invalid();

        for (var i = 0; i < next.GrantDecisions.Length; i++)
        {
            var current = next.GrantDecisions[i];
            if (i >= previous.GrantDecisions.Length)
            {
                if (current.Reservation.Index <= before)
                    throw Invalid();
                continue;
            }

            var prior = previous.GrantDecisions[i];
            if (prior.Intent != current.Intent || prior.Reservation != current.Reservation ||
                (prior.Decision != null && (prior.Decision != current.Decision || prior.Aborted != current.Aborted ||
                    prior.DonorResult != current.DonorResult)) ||
                (prior.Decision == null && current.Decision?.Index <= before) ||
                (prior.Credit != null && (current.Credit != prior.Credit || current.CreditedAt != prior.CreditedAt)) ||
                (prior.Credit == null && current.Credit != null && current.CreditedAt <= before) ||
                (prior.Released != null && prior != current) ||
                (prior.Released == null && current.Released != null && current.ClosedAt <= before))
                throw Invalid();
        }
    }

    private static InvalidDataException Invalid() => new("Invalid range quota reservation or settlement proof.");
}
