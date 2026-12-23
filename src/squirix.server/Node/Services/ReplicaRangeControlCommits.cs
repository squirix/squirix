using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Errors;
using Squirix.Server.Runtime.Contracts;

namespace Squirix.Server.Node.Services;

internal static class ReplicaRangeControlCommits
{
    extension(ReplicaGroupCommitter committer)
    {
        internal async Task<RangeTransferRecord> CommitControlAsync(RangeTransferRecord command, ulong? term, CancellationToken token)
        {
            var charge = HandoffCommitBounds.Charge(command.Identity.After, command.Identity.Through);
            return await committer.RangeControls.SubmitAsync(
                new RangeControlRun.Request(command, term),
                charge,
                committer.CommitControlsAsync,
                committer.CommitBudget,
                committer.BudgetTimeProvider,
                token).ConfigureAwait(false)
                ?? Utils.ThrowHelper.Throw<RangeTransferRecord>(ServerOpContract.SlotTransferInProgress());
        }

        private async Task<RangeTransferRecord?[]> CommitControlsAsync(
            HandoffCommitQueue<RangeControlRun.Request, RangeTransferRecord?>.Cohort batch, CancellationToken token)
        {
            await committer.WaitForLocalRecoveryAsync(token).ConfigureAwait(false);
            using var catchUp = await committer.CatchUpGate.LockAsync(token).ConfigureAwait(false);
            using var guard = await committer.Gate.LockAsync(token).ConfigureAwait(false);
            committer.RangeControls.Detach(batch);
            var (coordinator, factory) = await committer.EnsureStartedAsync(true, token).ConfigureAwait(false);
            var first = new HandoffLogPosition(committer.PeekNextIndex(), committer.Tenure!.Term);
            var group = committer.Applier.ReplicaGroup;
            if (committer.Registry.EntryPolicy.RangeCluster is not { } cluster ||
                committer.Applier.RangeParticipant is not { } participant ||
                committer.RunningPipeline?.VotingConfiguration is not { IsJoint: false } voting ||
                committer.Applier.RangePrefix is not { } prefix || first.Index != committer.Applier.AppliedIndex + 1 ||
                !prefix.Matches(cluster, group, voting.Index, new HandoffLogPosition(first.Index - 1, first.Term)) ||
                committer.Election?.ReadRoute() is not { HasAuthority: true } route || route.Term != first.Term)
                throw ServerOpContract.SlotTransferInProgress();

            var run = new RangeControlRun(batch.Commands.Count, prefix.ForkReplay(), first);
            var entries = new List<PreparedReplicaMutation>(batch.Commands.Count);
            for (var i = 0; i < batch.Commands.Count; i++)
            {
                var request = batch.Commands[i];
                if (request.Record.Group == group && request.Record.Identity.Cluster == cluster &&
                    request.Record.Identity.TargetConfiguration == voting.Index &&
                    run.Prepare(i, in request, participant.Authorizes) is { } entry)
                    entries.Add(factory.Rebuild(entry));
            }

            if (entries.Count > 0)
            {
                _ = await committer.CommitWithPreAppendResyncAsync(coordinator, entries[0], entries.Count > 1 ? [.. entries] : null).ConfigureAwait(false);
                committer.RunningPipeline?.Heartbeat(true);
            }

            var through = committer.Applier.AppliedIndex;
            var applied = committer.Applier.RangePrefix ?? Utils.ThrowHelper.Throw<RangeServingPrefix>(ServerOpContract.CommitOutcomeUnknown());
            var invalid = !applied.Matches(cluster, group, voting.Index, new HandoffLogPosition(through, first.Term)) ||
                committer.Election.ReadRoute() is not { HasAuthority: true } current || current.Term != first.Term;
            return invalid
                ? throw ServerOpContract.CommitOutcomeUnknown()
                : run.Results(applied.ForkReplay(), through);
        }
    }
}
