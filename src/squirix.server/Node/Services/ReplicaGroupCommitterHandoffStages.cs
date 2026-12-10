using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Node.Services;

/// <summary>Commits independent staging certificates and activations through an existing Raft append run.</summary>
internal static class ReplicaGroupCommitterHandoffStages
{
    extension(ReplicaGroupCommitter committer)
    {
        internal Task<ReplicaTargetStageState?> CommitStageRunItemAsync(ReplicaTargetStageRecord command, CancellationToken token) =>
            committer.HandoffStages.SubmitAsync(
                command,
                HandoffCommitBounds.Charge(command.Intent.Lower, command.Intent.Upper),
                committer.CommitStageRunUnderGateAsync,
                committer.CommitBudget,
                committer.BudgetTimeProvider,
                token);

        private async Task<ReplicaTargetStageState?[]> CommitStageRunUnderGateAsync(HandoffCommitQueue<ReplicaTargetStageRecord, ReplicaTargetStageState?>.Cohort batch, CancellationToken token)
        {
            if (committer.Applier.SourceAuthority is not { } authority || committer.Election == null ||
                !committer.Registry.TryGetLog(committer.GroupId, out var log))
                throw new InvalidOperationException("Handoff staging requires an elected dynamic data group.");

            await committer.WaitForLocalRecoveryAsync(token).ConfigureAwait(false);
            using var catchUp = await committer.CatchUpGate.LockAsync(token).ConfigureAwait(false);
            using var guard = await committer.Gate.LockAsync(token).ConfigureAwait(false);
            committer.HandoffStages.Detach(batch);

            var (coordinator, factory) = await committer.EnsureStartedAsync(true, token).ConfigureAwait(false);
            var first = new HandoffLogPosition(committer.PeekNextIndex(), committer.Tenure!.Term);
            var run = new HandoffStageRun(batch.Commands.Count, first);
            var entries = await committer.PrepareStageRunAsync(batch, run, log, authority, factory, token).ConfigureAwait(false);
            if (entries.Length > 0)
            {
                _ = await committer.CommitWithPreAppendResyncAsync(coordinator, entries[0], entries.Length > 1 ? entries : null).ConfigureAwait(false);
                committer.RunningPipeline?.Heartbeat(true);
            }

            var results = await run.ReadResultsAsync(log, committer.Applier.AppliedIndex, CancellationToken.None).ConfigureAwait(false);
            var through = LatestActivation(results);
            if (through != 0)
                await ReplicaGroupCommitterCommits.FlushHandoffActivationsAsync(committer, log, through, CancellationToken.None).ConfigureAwait(false);

            return results;
        }

        private async Task<PreparedReplicaMutation[]> PrepareStageRunAsync(
            HandoffCommitQueue<ReplicaTargetStageRecord, ReplicaTargetStageState?>.Cohort batch, HandoffStageRun run, IFollowerLog log, ReplicaSourceAuthority authority, ReplicaMutationFactory factory, CancellationToken token)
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
                if (command.Action == ReplicaTargetStageAction.Seal && command.Sequence > 0 &&
                    HandoffStageRun.MatchingStage(previous, command) == null &&
                    !await ReplicaGroupCommitterCommits.ValidateHandoffSealAsync(log, previous, command, token).ConfigureAwait(false))
                    continue;

                if (run.Prepare(i, command, previous) is { } entry)
                    entries.Add(factory.Rebuild(entry));
            }

            return [.. entries];
        }
    }

    private static ulong LatestActivation(ReplicaTargetStageState?[] results)
    {
        var through = 0UL;
        foreach (var result in results)
        {
            if (result is { ActivationDecisionIndex: > 0 })
                through = Math.Max(through, result.LastPosition.Index);
        }

        return through;
    }
}
