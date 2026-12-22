using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.IO;
using Squirix.Server.Runtime.Contracts;

namespace Squirix.Server.Cluster.Dynamic;

/// <summary>Orders slot and range reservations, per-slot intervals and mutually exclusive outcomes in the catalog log.</summary>
internal static class CatalogTransferLedger
{
    internal const int MaximumAttempts = 16;
    internal const int MaximumAttemptsPerGroup = 4;

    internal static bool Uses(ImmutableArray<CatalogTransferClaim> transfers, Guid group)
    {
        foreach (var transfer in transfers)
        {
            if (transfer.Source == group || transfer.Target == group)
                return true;
        }

        return false;
    }

    internal static void Validate(CatalogCheckpoint state)
    {
        var transfers = state.Transfers;
        if (transfers.IsDefaultOrEmpty)
            return;

        if (state.Groups == null || state.Slots == null)
            throw new InvalidDataException("Catalog transfers require ready groups and a serving map.");

        var previousSlot = -1;
        var groups = new Dictionary<Guid, CatalogTransferClaim>();
        var active = new Dictionary<Guid, int>();
        var attempts = 0;
        foreach (var claim in transfers)
        {
            if (claim?.IsValid(state.Slots, state.Groups, state.Revision) != true || claim.Slot <= previousSlot ||
                !ReserveGroup(groups, claim.Source, claim) || !ReserveGroup(groups, claim.Target, claim) ||
                HasVoterChange(state.Groups, claim.Source) || HasVoterChange(state.Groups, claim.Target) ||
                (claim.Batch != null && !ReserveAttempt(active, claim, ++attempts)))
                throw new InvalidDataException("Catalog checkpoint contains invalid, unordered or conflicting transfers.");

            previousSlot = claim.Slot;
        }
    }

    internal static void ValidateSuccessor(CatalogCheckpoint current, CatalogCheckpoint next)
    {
        foreach (var claim in next.Transfers)
        {
            var previous = Find(current.Transfers, claim.Slot);
            if (claim.ClaimIndex <= current.Revision && (previous == null || !Advances(previous, claim, current.Revision)))
                throw new InvalidDataException("Catalog checkpoint regressed a transfer or repeated its identity.");
        }

        foreach (var claim in current.Transfers)
        {
            if ((claim.Cursor != null || claim.Batch?.Decision != null) && !PreservesCommittedTransfer(claim, next, current.Revision))
                throw new InvalidDataException("Catalog checkpoint discarded a committed transfer decision or cursor.");
        }
    }

    internal static CatalogTransferClaim? Find(ImmutableArray<CatalogTransferClaim> transfers, int slot)
    {
        var low = 0;
        var high = transfers.Length - 1;
        while (low <= high)
        {
            var middle = low + ((high - low) / 2);
            var claim = transfers[middle];
            if (claim.Slot == slot)
                return claim;

            if (claim.Slot < slot)
                low = middle + 1;
            else
                high = middle - 1;
        }

        return null;
    }

    private static bool ReserveGroup(Dictionary<Guid, CatalogTransferClaim> claims, Guid group, CatalogTransferClaim next)
    {
        if (claims.TryAdd(group, next))
            return true;

        var previous = claims[group];
        return previous.Range != null && previous.Range == next.Range && previous.ClaimIndex == next.ClaimIndex &&
            previous.Source == next.Source && previous.Target == next.Target && previous.Epoch == next.Epoch;
    }

    private static bool ReserveAttempt(Dictionary<Guid, int> active, CatalogTransferClaim claim, int attempts) =>
        attempts <= MaximumAttempts && Count(active, claim.Source) && Count(active, claim.Target);

    private static bool Count(Dictionary<Guid, int> active, Guid group)
    {
        var count = active.GetValueOrDefault(group) + 1;
        active[group] = count;
        return count <= MaximumAttemptsPerGroup;
    }

    private static bool Advances(CatalogTransferClaim old, CatalogTransferClaim next, ulong previousRevision)
    {
        if (old.ClaimIndex != next.ClaimIndex || old.Range != next.Range || old.Source != next.Source || old.Target != next.Target || old.Epoch != next.Epoch ||
            old.CursorIndex > next.CursorIndex || (old.CursorIndex == next.CursorIndex && old.Cursor != next.Cursor))
            return false;

        var cursorAdvanced = old.CursorIndex == next.CursorIndex || (next.CursorIndex > previousRevision && next.Cursor?.IsAfter(old.Cursor) == true);
        return cursorAdvanced && BatchAdvances(old.Batch, next.Batch, previousRevision);
    }

    private static bool PreservesCommittedTransfer(CatalogTransferClaim previous, CatalogCheckpoint next, ulong revision)
    {
        // Later epochs may include additional moves. The immediate successor must be the committed target.
        if (next.Slots?.Find(previous.Slot) is { } owner && owner.Epoch > previous.Epoch)
            return owner.Epoch > previous.Epoch + 1 || owner.GroupId == previous.Target;

        var successor = Find(next.Transfers, previous.Slot);
        if (successor == null || successor.ClaimIndex != previous.ClaimIndex)
            return false;

        var batch = previous.Batch;
        return batch?.Decision == null || (successor.Batch is { } pending && PreservesDecision(batch, pending, revision)) ||
               (batch.Upper is { } upper && successor.Cursor is { } cursor &&
                successor.CursorIndex > revision && HandoffBoundary.Compare(cursor, upper) >= 0);
    }

    private static bool BatchAdvances(CatalogTransferBatch? previous, CatalogTransferBatch? next, ulong revision) =>
        next switch
        {
            null => true,
            { AttemptIndex: var attempt } when attempt > revision => true,
            _ when previous?.DecisionIndex > 0 => PreservesDecision(previous, next, revision),
            _ => previous?.AttemptIndex == next.AttemptIndex && previous.Upper == next.Upper &&
                 (next.DecisionIndex == 0 || next.DecisionIndex > revision),
        };

    private static bool PreservesDecision(CatalogTransferBatch previous, CatalogTransferBatch next, ulong revision) =>
        previous == next ||
        (previous.Decision != null && previous.PublishedActivation == null && next.PublishedActivation is { } applied &&
         next.PublicationIndex > revision && applied.Follows(previous.Decision.Ready) &&
         previous == next with { PublishedActivation = null, PublicationIndex = 0 });

    private static bool HasVoterChange(CatalogGroupDirectory groups, Guid group) => groups.FindPlacement(group)?.Learner is { Promotion: null };
}
