using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Node.Services;

/// <summary>Switches the leader's commit pipeline to the next catalog-authorized voting configuration.</summary>
internal static class ReplicaGroupCommitterVoting
{
    extension(ReplicaGroupCommitter committer)
    {
        internal async Task ReconcileVotingAsync(CatalogLearnerAssignment learner, ulong? verifiedPrefix, ulong term, CancellationToken cancellationToken)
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

            if (ReplicaVotingChange.Next(learner, in status, self) is not { } next ||
                (!status.VotingConfiguration!.IsJoint && (verifiedPrefix == null || verifiedPrefix < status.CommitIndex || verifiedPrefix < learner.Proof.CommitIndex)))
                return;

            // Fence read-index rounds and close the old coordinator before the new voting record is durable.
            election.Voting.SuspendAuthority();
            await committer.RetireCoordinatorAsync(false).ConfigureAwait(false);
            committer.ClearRun();
            var entry = new FollowerLogEntry(next.Index, next.Term, ReplicaVotingRecordCodec.Encode(next));
            var request = new FollowerLogAppendRequest(committer.Probe.SelfId, term, status.LastLogIndex, status.LastLogTerm, status.CommitIndex, new[] { entry });
            var appended = await log.AppendAsync(request, cancellationToken).ConfigureAwait(false);
            if (!appended.Success)
            {
                election.ObserveHigherTerm(appended.CurrentTerm);
                return;
            }

            // Recover the durable control entry in a coordinator whose quorum is the configuration just appended.
            await committer.StartAsync(cancellationToken).ConfigureAwait(false);
        }
    }
}
