using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Collections;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Node.Services;

/// <summary>Switches the leader's commit pipeline to the next catalog-authorized voting configuration.</summary>
internal static class ReplicaGroupCommitterVoting
{
    extension(ReplicaGroupCommitter committer)
    {
        internal async Task ReconcileVotingAsync(
            CatalogLearnerAssignment learner,
            (ReplicaEntryCatchUpSession Session, ReplicaFollowerCatchUp Lease, ulong HeldThrough)? verified,
            ulong term,
            CancellationToken cancellationToken)
        {
            if (learner.Proof == null || committer.Election is not { } election)
                return;

            using var catchUp = await committer.CatchUpGate.LockAsync(cancellationToken).ConfigureAwait(false);
            using var guard = await committer.Gate.LockAsync(cancellationToken).ConfigureAwait(false);
            var view = election.ReadRoute();
            if (!view.HasAuthority || view.Term != term || committer.IsRetiring || !committer.Registry.TryGetLog(committer.GroupId, out var log))
                return;

            var status = await log.GetStatusAsync(cancellationToken).ConfigureAwait(false);
            var self = committer.Probe.SelfId;
            if (status.CurrentTerm != term)
                return;

            if (status.VotingConfiguration is { IsJoint: true } current && current.Index <= status.CommitIndex && !current.CanVoteInNewConfiguration(self))
            {
                election.Voting.YieldLeadership(term);
                return;
            }

            if (ReplicaVotingChange.Next(learner, in status, self) is not { } next)
                return;

            var requiredPrefix = Math.Max(status.CommitIndex, learner.Proof.CommitIndex);
            if (!status.VotingConfiguration!.IsJoint &&
                !await EnsureLearnerPrefixAsync(verified, requiredPrefix, committer.BudgetTimeProvider, cancellationToken).ConfigureAwait(false))
                return;

            view = election.ReadRoute();
            if (!view.HasAuthority || view.Term != term || committer.IsRetiring)
                return;

            if (!committer.CanReconfigure(in status))
                return;

            // Fence read-index rounds and close the old coordinator before the new voting record is durable.
            election.Voting.SuspendAuthority();
            await committer.RetireCoordinatorAsync(false).ConfigureAwait(false);
            committer.ClearRun();
            var entry = new FollowerLogEntry(next.Index, next.Term, ReplicaVotingRecordCodec.Encode(next));
            var entries = new OneOrMany<FollowerLogEntry>(entry);
            var request = new FollowerLogAppendRequest(committer.Probe.SelfId, term, status.LastLogIndex, status.LastLogTerm, status.CommitIndex, entries);
            var appended = await log.AppendAsync(request, cancellationToken).ConfigureAwait(false);
            if (!appended.Success)
            {
                election.ObserveHigherTerm(appended.CurrentTerm);
                return;
            }

            // Recover the durable control entry in a coordinator whose quorum is the configuration just appended.
            await committer.StartAsync(cancellationToken).ConfigureAwait(false);
        }

        private bool CanReconfigure(in FollowerLogStatus status)
        {
            // A committed but unapplied freeze, or an uncommitted tail, cannot be certified by the old prefix.
            return committer.Applier.RangeCluster == null || (status.LastLogIndex == status.CommitIndex && committer.Applier.AppliedIndex == status.CommitIndex &&
                                                              committer.Applier.RangePrefix?.CanReconfigure(status.CommitIndex, status.VotingConfiguration!.Index) == true);
        }
    }

    private static async Task<bool> EnsureLearnerPrefixAsync(
        (ReplicaEntryCatchUpSession Session, ReplicaFollowerCatchUp Lease, ulong HeldThrough)? verified,
        ulong requiredPrefix,
        TimeProvider clock,
        CancellationToken cancellationToken)
    {
        if (verified is not { } copy)
            return false;

        if (copy.HeldThrough >= requiredPrefix)
            return true;

        // Writes may have advanced the prefix during bulk catch-up. The admission gates hold it still for this bounded check.
        var result = await copy.Session.FinalizeAsync(copy.Lease, (ReplicaVerificationProbe.ProbeTimeout, clock), cancellationToken).ConfigureAwait(false);
        return result.Outcome == ReplicaCatchUpOutcome.CaughtUp && result.HeldThrough >= requiredPrefix;
    }
}
