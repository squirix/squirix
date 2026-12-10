using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Node.Services;

/// <summary>The follower verification of <see cref="ReplicaGroupCommitter" />, which regains the write quorum of a restarted group.</summary>
internal static class ReplicaGroupCommitterVerification
{
    extension(ReplicaGroupCommitter committer)
    {
        /// <summary>Verifies non-ready replica slots against the leader log so a restarted group regains its write quorum.</summary>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>
        /// The verification state: <see cref="ReplicaVerification.Pending" /> while some follower is not yet verified or an uncommitted
        /// tail is not yet committed; <see cref="ReplicaVerification.Blocked" /> while the log is not ready, its uncommitted tail holds
        /// no entry of the current term, or a static leader's log moved past term one.
        /// </returns>
        /// <remarks>
        /// Followers are probed without holding the commit gate, so a dead or slow peer never delays writes; a follower that lacks entries,
        /// the uncommitted tail included, is caught up afterwards by the readiness service through its sender. Only when some follower answered does the gate get taken to start the coordinator (which
        /// recovers the tail), re-check that the leader tail did not move, admit the verified slots, and commit what they now cover.
        /// </remarks>
        internal Task<ReplicaVerification> VerifyReplicasAsync(CancellationToken cancellationToken) => committer.VerifyReplicasAsync(false, cancellationToken);

        /// <summary>Verifies non-ready replica slots against the leader log, optionally ending the follower probing once a majority answered.</summary>
        /// <param name="untilMajority">
        /// Whether to give up the probes of silent followers once enough followers accepted the probe or reported a log mismatch to form a
        /// majority with the slots that count (an incomplete follower does not count); otherwise every follower is awaited, a silent one for its whole probe timeout.
        /// </param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The verification state, as for <see cref="VerifyReplicasAsync(ReplicaGroupCommitter, CancellationToken)" />.</returns>
        /// <remarks>A quick pass lets a newly elected leader admit the followers that answer without waiting for one that is dead.</remarks>
        internal async Task<ReplicaVerification> VerifyReplicasAsync(bool untilMajority, CancellationToken cancellationToken)
        {
            committer.ThrowIfDisposed();
            await committer.WaitForLocalRecoveryAsync(cancellationToken).ConfigureAwait(false);
            committer.ThrowIfDisposed();
            if (!committer.Registry.TryGetLog(committer.GroupId, out var log))
                return ReplicaVerification.Blocked;

            // A committer that leads by election verifies nothing once it no longer leads, and verifies in its led term while it does.
            var tenure = committer.Tenure;
            if (committer.Election != null && tenure == null)
                return ReplicaVerification.Blocked;

            // A committed entry that failed to apply is retried here, so a leader nobody writes to still regains its memory: with an empty
            // tail and every slot ready the pass below takes no gate and would never apply it.
            if (committer.ApplyProgress().IsBehind && !await committer.RetryBehindApplyAsync(tenure, cancellationToken).ConfigureAwait(false))
                return ReplicaVerification.Blocked;

            // A leadership that stepped down contacts no follower, which would keep it from campaigning; the retirement ends the pass.
            if (committer.IsRetiring)
                return ReplicaVerification.Blocked;

            var snapshot = await committer.Probe.ProbeAsync(log, tenure?.Term ?? 0UL, untilMajority, cancellationToken).ConfigureAwait(false);
            if (snapshot.Verdict is { } verdict)
                return verdict;

            using var guard = await committer.Gate.LockAsync(cancellationToken).ConfigureAwait(false);
            committer.ThrowIfDisposed();

            // A retirement may have run while the probe was out: the snapshot then belongs to a leadership that is over, or to one that
            // is retiring, whose senders are closed and must not be replaced by a new pipeline.
            if (committer.IsRetiring || (committer.Election != null && !ReferenceEquals(committer.Tenure, tenure)))
                return ReplicaVerification.Blocked;

            try
            {
                return await committer.AdmitVerifiedAsync(log, snapshot, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception exception) when (exception is StaticLeaderTermExceededException or ReplicaUnseededException)
            {
                // An election raised the log past term one while the probe was out, or the copy is not complete: the start refused before
                // any append, and the next probe reports the blocked group.
                return ReplicaVerification.Blocked;
            }
        }

        /// <summary>Applies the committed entries a failed apply left behind, under the commit gate.</summary>
        /// <param name="tenure">The leadership the verification pass belongs to; <see langword="null" /> for a static leader.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns><see langword="false" /> when a retirement ended the leadership while the pass waited for the gate; otherwise <see langword="true" />.</returns>
        /// <remarks>The outcome of the apply does not change the verdict of the pass: a fault is logged by the committer and retried by the next pass.</remarks>
        private async Task<bool> RetryBehindApplyAsync(ReplicaLeaderTenure? tenure, CancellationToken cancellationToken)
        {
            using var guard = await committer.Gate.LockAsync(cancellationToken).ConfigureAwait(false);
            committer.ThrowIfDisposed();
            if (committer.Election != null && !ReferenceEquals(committer.Tenure, tenure))
                return false;

            _ = await committer.TryApplyPendingAsync().ConfigureAwait(false);
            return true;
        }

        /// <summary>Admits the followers verified outside the gate and commits what the verified slots now cover.</summary>
        /// <param name="log">The owned group log.</param>
        /// <param name="snapshot">The follower probing taken outside the gate.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The verification state.</returns>
        /// <remarks>Runs under the commit gate.</remarks>
        private async Task<ReplicaVerification> AdmitVerifiedAsync(
            IFollowerLog log,
            ReplicaVerificationSnapshot snapshot,
            CancellationToken cancellationToken)
        {
            // A coordinator that still retains entries is never replaced (its restart refuses): the verified slots are admitted into it,
            // and its resolver commits and applies what they now cover. Otherwise the coordinator starts here, recovering the log tail.
            var coordinator = !await committer.TryApplyPendingAsync().ConfigureAwait(false) && committer.Coordinator is { } retained
                ? retained
                : (await committer.EnsureStartedAsync(false, cancellationToken).ConfigureAwait(false)).Coordinator;
            var voting = committer.RunningPipeline?.VotingConfiguration;
            if (voting != null && (snapshot.Status.VotingConfiguration is not { } probed || !voting.SameConfiguration(probed)))
                return ReplicaVerification.Pending;

            var eligibility = await committer.Probe.AdmitVerifiedSlotsAsync(log, snapshot, coordinator, cancellationToken).ConfigureAwait(false);
            if (committer.RunningPipeline is { } pipeline)
                committer.Probe.OfferCatchUp(snapshot.Answered, pipeline.CatchUpTargetFor);

            var applied = await committer.TryApplyPendingAsync().ConfigureAwait(false);
            return applied && eligibility.AllCanCountInWriteQuorum() ? ReplicaVerification.AllReady : ReplicaVerification.Pending;
        }
    }
}
