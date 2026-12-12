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

    internal static CatalogCheckpoint Apply(CatalogCheckpoint state, CatalogTransferCommand command, ulong revision)
    {
        if (!command.HasShape() || state.Slots is not { } slots || state.Groups is not { } groups)
            return state;

        var claim = Find(state.Transfers, command.Slot);
        return command.Action switch
        {
            CatalogTransferAction.Claim => Claim(state, groups, slots, command, revision),
            _ when claim?.ClaimIndex == command.ClaimIndex => Transition(state, slots, claim, command, revision),
            _ => state,
        };
    }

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

    internal static CatalogTransferClaim? First(ImmutableArray<CatalogTransferClaim> transfers)
    {
        CatalogTransferClaim? first = null;
        foreach (var claim in transfers)
        {
            if (first == null || claim.ClaimIndex < first.ClaimIndex ||
                (claim.ClaimIndex == first.ClaimIndex && claim.Slot < first.Slot))
                first = claim;
        }

        return first;
    }

    internal static bool CanBegin(ImmutableArray<CatalogTransferClaim> transfers, CatalogTransferClaim claim)
    {
        var attempts = 0;
        var shared = 0;
        foreach (var current in transfers)
        {
            if (current.Batch == null)
                continue;

            attempts++;
            if (UsesGroup(current, claim.Source) || UsesGroup(current, claim.Target))
                shared++;
        }

        // A durable range already excludes any other range using either group.
        return attempts < MaximumAttempts && shared < MaximumAttemptsPerGroup;
    }

    private static CatalogCheckpoint Claim(CatalogCheckpoint state, CatalogGroupDirectory groups, CatalogSlotMap slots, CatalogTransferCommand command, ulong revision)
    {
        if (!groups.HasProof(command.Source) || !groups.HasProof(command.Target) ||
            HasVoterChange(groups, command.Source) || HasVoterChange(groups, command.Target) ||
            Uses(state.Transfers, command.Source) || Uses(state.Transfers, command.Target))
            return state;

        var end = command.Range?.End ?? command.Slot + 1;
        var claims = ImmutableArray.CreateBuilder<CatalogTransferClaim>(end - command.Slot);
        for (var slot = command.Slot; slot < end; slot++)
        {
            var owner = slots.Find(slot);
            if (owner.GroupId != command.Source || owner.Epoch != command.Epoch || Find(state.Transfers, slot) != null)
                return state;

            claims.Add(new CatalogTransferClaim(slot, command.Source, command.Target, command.Epoch, revision, Range: command.Range));
        }

        var ordered = state.Transfers.AddRange(claims.DrainToImmutable()).Sort(static (left, right) => left.Slot.CompareTo(right.Slot));
        return state with { Transfers = ordered };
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

    private static bool UsesGroup(CatalogTransferClaim claim, Guid group) => claim.Source == group || claim.Target == group;

    private static CatalogCheckpoint Transition(CatalogCheckpoint state, CatalogSlotMap slots, CatalogTransferClaim claim, CatalogTransferCommand command, ulong revision)
    {
        var batch = claim.Batch;
        return command.Action switch
        {
            CatalogTransferAction.BeginBatch when batch == null && command.CursorIndex == claim.CursorIndex &&
                command.Upper?.IsAfter(claim.Cursor) != false && CanBegin(state.Transfers, claim) =>
                Replace(state, claim, claim with { Batch = new CatalogTransferBatch(revision, command.Upper) }),
            CatalogTransferAction.Cancel when batch == null && claim.Cursor == null =>
                state with { Transfers = state.Transfers.Remove(claim) },
            _ when batch == null || batch.AttemptIndex != command.AttemptIndex => state,
            CatalogTransferAction.Decide when batch.DecisionIndex == 0 =>
                Replace(state, claim, claim with { Batch = batch with { Decision = command.Decision, DecisionIndex = revision } }),
            CatalogTransferAction.AbortBatch when batch.DecisionIndex == 0 =>
                Replace(state, claim, claim with { Batch = batch with { DecisionIndex = revision } }),
            CatalogTransferAction.ObserveAbort when batch.IsAborted =>
                Replace(state, claim, claim with { Batch = null }),
            CatalogTransferAction.PublishActivation when batch.PublishedActivation == null && batch.Decision is { } chosen &&
                command.Observation is { } applied && applied.Follows(chosen.Ready) && revision > batch.DecisionIndex =>
                Replace(state, claim, claim with { Batch = batch with { PublishedActivation = applied, PublicationIndex = revision } }),
            CatalogTransferAction.ObserveActivation when batch.Decision is { } decision && command.Observation is { } seen &&
                seen.Follows(decision.Ready) && (batch.PublishedActivation == null || batch.PublishedActivation == seen) =>
                Activate(state, slots, claim, batch, revision),
            _ => state,
        };
    }

    private static CatalogCheckpoint Replace(CatalogCheckpoint state, CatalogTransferClaim previous, CatalogTransferClaim next) =>
        state with { Transfers = state.Transfers.Replace(previous, next) };

    private static CatalogCheckpoint Activate(CatalogCheckpoint state, CatalogSlotMap slots, CatalogTransferClaim claim, CatalogTransferBatch batch, ulong revision) =>
        batch.Upper is { } cursor
            ? Replace(state, claim, claim with { Cursor = cursor, CursorIndex = revision, Batch = null })
            : state with
            {
                Slots = slots.Move(claim.Slot, slots.Find(claim.Slot), claim.Target, revision),
                Transfers = state.Transfers.Remove(claim),
            };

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
