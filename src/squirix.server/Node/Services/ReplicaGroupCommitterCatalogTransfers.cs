using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Utils;

namespace Squirix.Server.Node.Services;

/// <summary>Appends independent catalog transfers with per-command positions and deterministic refusals.</summary>
internal static class ReplicaGroupCommitterCatalogTransfers
{
    extension(ReplicaGroupCommitter committer)
    {
        internal Task<bool> CommitTransferAsync(Guid cluster, CatalogTransferCommand command, CancellationToken token)
        {
            if (committer.Tenure is not { Authorized: true } tenure)
                return Task.FromResult(false);

            var bytes = HandoffCommitBounds.Charge(null, command.Upper);
            return bytes <= HandoffCommitBounds.MaximumBytes
                ? committer.CatalogTransfers.SubmitAsync(
                    (cluster, tenure.Term, command), bytes, committer.CommitTransferRunAsync, committer.CommitBudget, committer.BudgetTimeProvider, token)
                : committer.CommitLargeTransferAsync(cluster, tenure.Term, command, token);
        }

        private async Task<bool> CommitLargeTransferAsync(Guid cluster, ulong term, CatalogTransferCommand command, CancellationToken token)
        {
            var batch = new HandoffCommitQueue<(Guid Cluster, ulong Term, CatalogTransferCommand Command), bool>.Cohort();
            batch.Commands.Add((cluster, term, command));
            var results = await committer.CommitTransferRunAsync(batch, token).ConfigureAwait(false);
            return results[0];
        }

        private async Task<bool[]> CommitTransferRunAsync(
            HandoffCommitQueue<(Guid Cluster, ulong Term, CatalogTransferCommand Command), bool>.Cohort batch, CancellationToken token)
        {
            if (committer.Applier.Catalog is not { } catalog || committer.Election == null)
                throw new InvalidOperationException("Catalog transfers require an elected metadata group.");

            await committer.WaitForLocalRecoveryAsync(token).ConfigureAwait(false);
            using var catchUp = await committer.CatchUpGate.LockAsync(token).ConfigureAwait(false);
            using var guard = await committer.Gate.LockAsync(token).ConfigureAwait(false);
            committer.CatalogTransfers.Detach(batch);

            var (coordinator, factory) = await committer.EnsureStartedAsync(true, token).ConfigureAwait(false);
            var results = new bool[batch.Commands.Count];
            var first = committer.PeekNextIndex();
            var term = committer.Tenure!.Term;
            var run = catalog.Current is { } view ? Prepare(batch, view, first, term, factory, results) : [];
            if (run.Length == 0)
                return results;

            _ = await committer.CommitWithPreAppendResyncAsync(coordinator, run[0], run.Length > 1 ? run : null).ConfigureAwait(false);
            committer.RunningPipeline?.Heartbeat(true);
            return catalog.Current is { } published && published.Revision >= run[^1].LogIndex
                ? results
                : ThrowHelper.Throw<bool[]>(new InvalidOperationException("The catalog did not publish the committed transfer run."));
        }
    }

    private static PreparedReplicaMutation[] Prepare(
        HandoffCommitQueue<(Guid Cluster, ulong Term, CatalogTransferCommand Command), bool>.Cohort batch,
        CatalogCheckpoint view,
        ulong first,
        ulong term,
        ReplicaMutationFactory factory,
        bool[] results)
    {
        var run = new List<PreparedReplicaMutation>(batch.Commands.Count);
        var slots = new HashSet<int>();
        for (var i = 0; i < batch.Commands.Count; i++)
        {
            var (cluster, admittedTerm, command) = batch.Commands[i];
            if (cluster != view.ClusterId || admittedTerm != term || slots.Contains(command.Slot))
                continue;

            var index = first + ulong.CreateChecked(run.Count);
            var next = CatalogTransferLedger.Apply(view, command, index);
            if (ReferenceEquals(view, next))
                continue;

            view = next;
            _ = slots.Add(command.Slot);
            run.Add(factory.PrepareCatalog(Entry(cluster, command) with { Index = index, Term = term }));
            results[i] = true;
        }

        return [.. run];
    }

    private static CatalogLogCommand Entry(Guid cluster, CatalogTransferCommand command) =>
        new(1, cluster, 0, 0, CatalogOperation.Transfer, null, null, null, Transfer: command);
}
