using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Errors;
using Squirix.Server.Utils;

namespace Squirix.Server.Node.Services;

/// <summary>Coalesces two independently fenced handoff steps during a single catalog leadership tenure.</summary>
internal sealed class CatalogHandoffBatch
{
    private static readonly TimeSpan PartnerWindow = TimeSpan.FromMilliseconds(4);
    private readonly Func<HandoffCommitQueue<CatalogLogCommand, CatalogCheckpoint?>.Cohort, CancellationToken, Task<CatalogCheckpoint?[]>> _commit;
    private readonly ReplicaGroupCommitter _leader;
    private readonly HandoffCommitQueue<CatalogLogCommand, CatalogCheckpoint?> _queue = new();
    private readonly Func<CatalogLogCommand, CancellationToken, Task<CatalogCheckpoint>> _single;
    private readonly ReplicaLeaderTenure _tenure;

    internal CatalogHandoffBatch(
        ReplicaGroupCommitter leader,
        ReplicaLeaderTenure tenure,
        Func<CatalogLogCommand, CancellationToken, Task<CatalogCheckpoint>> single)
    {
        _leader = leader;
        _tenure = tenure;
        _single = single;
        _commit = CommitAsync;
    }

    internal static bool CanPair(CatalogCheckpoint state, RangeCatalogCommand command)
    {
        if (state.Ranges?.Metadata is not { Expansion: { Completed: 0 } expansion, Removal: null } metadata ||
            command.Change is not { IsSplitTransfer: true } change || change.Plan != expansion.Plan ||
            command.Action is not (RangeCatalogAction.Commit or RangeCatalogAction.Publish or RangeCatalogAction.Release))
            return false;

        foreach (var item in metadata.Decisions)
        {
            if (item is { Released: 0, Aborted: false, Change.IsSplitTransfer: true } && item.Change.Plan == change.Plan &&
                item.Change.Parents[0].Owner != change.Parents[0].Owner)
                return true;
        }

        return false;
    }

    internal static RangeCatalogCommand? Prepare(
        CatalogCheckpoint original,
        ref CatalogCheckpoint projected,
        RangeCatalogCommand step,
        ulong term)
    {
        // Both workers must have read the exact base held under the gate. Only our
        // own preceding step may advance it, never an intervening external command.
        if (step.ExpectedRevision != original.Revision || !CanPair(original, step) || !step.HasShape() || AlreadyAdvanced(original, projected, step))
            return null;

        var command = step with { ExpectedRevision = projected.Revision };
        var index = checked(projected.Revision + 1);
        var next = RangeDecisionLedger.Apply(projected, command, index, term);
        if (next.Revision != index)
            return null;

        projected = next;
        return command;
    }

    internal async Task<CatalogCheckpoint> SubmitAsync(CatalogLogCommand command, CancellationToken token)
    {
        if (command.Operation != CatalogOperation.Range || command.Range is not { Change.IsSplitTransfer: true } step ||
            step.Action is not (RangeCatalogAction.Commit or RangeCatalogAction.Publish or RangeCatalogAction.Release))
            return await _single(command, token).ConfigureAwait(false);

        // A partner may have finished while the quorum reads were in flight.
        // Do not append a stale release even when there is no longer a partner to wait for.
        if (_leader.Applier.Catalog?.Current is not { } state || step.ExpectedRevision != state.Revision || !Authorized())
            throw ServerOpContract.SlotTransferInProgress();
        if (!CanPair(state, step))
            return await _single(command, token).ConfigureAwait(false);

        // These fixed-shape commands have no key cursors. Reserve half the queue for each source.
        const int charge = HandoffCommitBounds.MaximumBytes / 2;
        var result = await _queue.SubmitAsync(command, charge, _commit, _leader.CommitBudget, _leader.BudgetTimeProvider, token).ConfigureAwait(false);
        return result ?? ThrowHelper.Throw<CatalogCheckpoint>(ServerOpContract.SlotTransferInProgress());
    }

    private static bool AlreadyAdvanced(CatalogCheckpoint original, CatalogCheckpoint projected, RangeCatalogCommand step)
    {
        if (original.Revision == projected.Revision)
            return false;

        foreach (var item in projected.Ranges!.Metadata.Decisions)
        {
            if (item.Change.Parents[0].Owner == step.Change!.Parents[0].Owner &&
                (item.Decision > original.Revision || item.Published > original.Revision || item.Released > original.Revision))
                return true;
        }

        return false;
    }

    private async Task<CatalogCheckpoint?[]> CommitAsync(HandoffCommitQueue<CatalogLogCommand, CatalogCheckpoint?>.Cohort batch, CancellationToken budget)
    {
        using var lifetime = CancellationTokenSource.CreateLinkedTokenSource(budget, _tenure.Token);
        var token = lifetime.Token;
        await _queue.WaitForPartnerAsync(batch, PartnerWindow, _leader.BudgetTimeProvider, token).ConfigureAwait(false);
        await _leader.WaitForLocalRecoveryAsync(token).ConfigureAwait(false);
        using var catchUp = await _leader.CatchUpGate.LockAsync(token).ConfigureAwait(false);
        using var guard = await _leader.Gate.LockAsync(token).ConfigureAwait(false);
        _queue.Detach(batch);
        var (coordinator, factory) = await _leader.EnsureStartedAsync(true, token).ConfigureAwait(false);
        if (!Authorized() || _leader.Applier.Catalog?.Current is not { } original || _leader.PeekNextIndex() != original.Revision + 1)
            throw ServerOpContract.SlotTransferInProgress();

        var commands = batch.Commands;
        var results = new CatalogCheckpoint?[commands.Count];
        var entries = new List<PreparedReplicaMutation>(commands.Count);
        var projected = original;
        for (var i = 0; i < commands.Count; i++)
        {
            var proposal = commands[i];
            if (proposal.ClusterId != original.ClusterId || Prepare(original, ref projected, proposal.Range!, _tenure.Term) is not { } step)
                continue;

            var stamped = proposal with { Term = _tenure.Term, Index = projected.Revision, Range = step };
            entries.Add(factory.PrepareCatalog(stamped));
            results[i] = projected;
        }

        if (entries.Count == 0)
            return results;

        token.ThrowIfCancellationRequested();
        _ = await _leader.CommitWithPreAppendResyncAsync(coordinator, entries[0], entries.Count > 1 ? [.. entries] : null).ConfigureAwait(false);
        if (!Authorized() || _leader.Applier.Catalog.Current is not { } published || published.Revision != projected.Revision)
            throw ServerOpContract.CommitOutcomeUnknown();

        // Never return speculative state. The driver checks each attempt's proofs independently.
        for (var i = 0; i < results.Length; i++)
        {
            if (results[i] != null)
                results[i] = published;
        }

        return results;
    }

    private bool Authorized() => ReferenceEquals(_leader.Tenure, _tenure) && _tenure.Authorized &&
                                 _leader.Election?.ReadRoute() is { HasAuthority: true } route && route.Term == _tenure.Term;
}
