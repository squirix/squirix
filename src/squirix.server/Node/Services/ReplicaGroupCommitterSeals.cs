using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Errors;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Node.Services;

/// <summary>Commits independent zero-chunk certificates through an existing Raft append run.</summary>
internal static class ReplicaGroupCommitterSeals
{
    extension(ReplicaGroupCommitter committer)
    {
        internal async Task<ReplicaTargetStageState?> CommitEmptySealAsync(ReplicaTargetStageRecord command, CancellationToken token)
        {
            token.ThrowIfCancellationRequested();
            var (batch, offset, leads) = committer.HandoffSeals.Join(command, HandoffSealQueue.Charge(command));
            if (batch == null)
                return null;

            if (leads)
                await committer.LeadEmptySealsAsync(batch).ConfigureAwait(false);

            var waitToken = leads ? CancellationToken.None : token;
            var results = await batch.Completion.Task.WaitAsync(waitToken).ConfigureAwait(false);
            return results[offset];
        }

        private async Task LeadEmptySealsAsync(HandoffSealQueue.Cohort batch)
        {
            using var budget = new CancellationTokenSource(committer.CommitBudget, committer.BudgetTimeProvider);
            try
            {
                var results = await committer.CommitEmptySealsUnderGateAsync(batch, budget.Token).ConfigureAwait(false);
                batch.Completion.SetResult(results);
            }
            catch (OperationCanceledException) when (budget.IsCancellationRequested)
            {
                batch.Completion.SetException(ServerOpContract.TooManyRequests(ReplicaGroupCommitter.CommitBudgetRefusalReason));
            }
            catch (Exception error)
            {
                batch.Completion.SetException(error);
            }
            finally
            {
                committer.HandoffSeals.Detach(batch);
            }
        }

        private async Task<ReplicaTargetStageState?[]> CommitEmptySealsUnderGateAsync(HandoffSealQueue.Cohort batch, CancellationToken token)
        {
            if (committer.Applier.SourceAuthority is not { } authority || committer.Election == null ||
                !committer.Registry.TryGetLog(committer.GroupId, out var log))
                throw new InvalidOperationException("Handoff staging requires an elected dynamic data group.");

            await committer.WaitForLocalRecoveryAsync(token).ConfigureAwait(false);
            using var catchUp = await committer.CatchUpGate.LockAsync(token).ConfigureAwait(false);
            using var guard = await committer.Gate.LockAsync(token).ConfigureAwait(false);
            committer.HandoffSeals.Detach(batch);

            var (coordinator, factory) = await committer.EnsureStartedAsync(true, token).ConfigureAwait(false);
            var first = new HandoffLogPosition(committer.PeekNextIndex(), committer.Tenure!.Term);
            var run = new HandoffSealRun(batch.Commands.Count, first);
            var entries = await committer.PrepareEmptySealRunAsync(batch, run, log, authority, factory, token).ConfigureAwait(false);
            if (entries.Length > 0)
            {
                _ = await committer.CommitWithPreAppendResyncAsync(coordinator, entries[0], entries.Length > 1 ? entries : null).ConfigureAwait(false);
                committer.RunningPipeline?.Heartbeat(true);
            }

            return await run.ReadResultsAsync(log, committer.Applier.AppliedIndex, CancellationToken.None).ConfigureAwait(false);
        }

        private async Task<PreparedReplicaMutation[]> PrepareEmptySealRunAsync(
            HandoffSealQueue.Cohort batch, HandoffSealRun run, IFollowerLog log, ReplicaSourceAuthority authority, ReplicaMutationFactory factory, CancellationToken token)
        {
            var entries = new List<PreparedReplicaMutation>(batch.Commands.Count);
            var status = await log.GetStatusAsync(token).ConfigureAwait(false);
            if (committer.Applier.AppliedIndex < status.CommitIndex)
                return [];

            for (var i = 0; i < batch.Commands.Count; i++)
            {
                var command = batch.Commands[i];
                if (!ReplicaGroupCommitterCommits.AuthorizesHandoffStage(committer, command, authority))
                    continue;

                var previous = await log.ReadTargetStageAsync(command.Intent.Slot, status.CommitIndex, token).ConfigureAwait(false);
                if (run.Prepare(i, command, previous) is { } entry)
                    entries.Add(factory.Rebuild(entry));
            }

            return [.. entries];
        }
    }
}
