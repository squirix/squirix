using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.IO;

namespace Squirix.Server.Cluster.Dynamic;

/// <summary>Orders one slot claim, its immutable intervals and the mutually exclusive outcomes in the catalog log.</summary>
internal static class CatalogTransferLedger
{
    internal static CatalogCheckpoint Apply(CatalogCheckpoint state, CatalogTransferCommand command, ulong revision)
    {
        if (!command.HasShape() || state.Slots is not { } slots || state.Groups is not { } groups)
            return state;

        var claim = Find(state.Transfers, command.Slot);
        return command.Action switch
        {
            CatalogTransferAction.Claim when claim == null => Claim(state, groups, slots, command, revision),
            CatalogTransferAction.Claim => state,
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

        var slots = new HashSet<int>();
        var groups = new HashSet<Guid>();
        foreach (var claim in transfers)
        {
            if (claim?.IsValid(state.Slots, state.Groups, state.Revision) != true || !slots.Add(claim.Slot) ||
                !groups.Add(claim.Source) || !groups.Add(claim.Target) ||
                HasVoterChange(state.Groups, claim.Source) || HasVoterChange(state.Groups, claim.Target))
                throw new InvalidDataException("Catalog checkpoint contains invalid or conflicting transfers.");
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
    }

    internal static CatalogTransferClaim? Find(ImmutableArray<CatalogTransferClaim> transfers, int slot)
    {
        foreach (var claim in transfers)
        {
            if (claim.Slot == slot)
                return claim;
        }

        return null;
    }

    private static CatalogCheckpoint Claim(CatalogCheckpoint state, CatalogGroupDirectory groups, CatalogSlotMap slots, CatalogTransferCommand command, ulong revision)
    {
        var owner = slots.Find(command.Slot);
        if (owner.GroupId != command.Source || owner.Epoch != command.Epoch ||
            !groups.HasProof(command.Source) || !groups.HasProof(command.Target) ||
            HasVoterChange(groups, command.Source) || HasVoterChange(groups, command.Target) ||
            Uses(state.Transfers, command.Source) || Uses(state.Transfers, command.Target))
            return state;

        var claim = new CatalogTransferClaim(command.Slot, command.Source, command.Target, command.Epoch, revision);
        return state with { Transfers = state.Transfers.Add(claim) };
    }

    private static CatalogCheckpoint Transition(CatalogCheckpoint state, CatalogSlotMap slots, CatalogTransferClaim claim, CatalogTransferCommand command, ulong revision)
    {
        var batch = claim.Batch;
        return command.Action switch
        {
            CatalogTransferAction.BeginBatch when batch == null && command.CursorIndex == claim.CursorIndex && command.Upper?.IsAfter(claim.Cursor) != false =>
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
            CatalogTransferAction.ObserveActivation when batch.Decision is { } decision && command.Observation is { } seen && seen.Follows(decision.Ready) =>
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
        if (old.ClaimIndex != next.ClaimIndex || old.Source != next.Source || old.Target != next.Target || old.Epoch != next.Epoch ||
            old.CursorIndex > next.CursorIndex || (old.CursorIndex == next.CursorIndex && old.Cursor != next.Cursor))
            return false;

        var cursorAdvanced = old.CursorIndex == next.CursorIndex || (next.CursorIndex > previousRevision && next.Cursor?.IsAfter(old.Cursor) == true);
        return cursorAdvanced && BatchAdvances(old.Batch, next.Batch, previousRevision);
    }

    private static bool BatchAdvances(CatalogTransferBatch? previous, CatalogTransferBatch? next, ulong revision) =>
        next switch
        {
            null => true,
            { AttemptIndex: var attempt } when attempt > revision => true,
            _ when previous?.DecisionIndex > 0 => previous == next,
            _ => previous?.AttemptIndex == next.AttemptIndex && previous.Upper == next.Upper &&
                 (next.DecisionIndex == 0 || next.DecisionIndex > revision),
        };

    private static bool HasVoterChange(CatalogGroupDirectory groups, Guid group) => groups.FindPlacement(group)?.Learner is { Promotion: null };
}
