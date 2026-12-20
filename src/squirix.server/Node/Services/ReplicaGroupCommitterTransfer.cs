using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Node.Services;

/// <summary>The capture of the state a leader sends to a follower that cannot be caught up from its log, taken under the commit gate of <see cref="ReplicaGroupCommitter" />.</summary>
internal static class ReplicaGroupCommitterTransfer
{
    extension(ReplicaGroupCommitter committer)
    {
        /// <summary>Captures the group snapshot at the applied index of the led group and pins the log at it.</summary>
        /// <param name="target">The leader pipeline and term under which the catch-up runs.</param>
        /// <param name="durability">The node cache journal whose frames the applies appended.</param>
        /// <param name="pin">The hold of the transfer attempt; it is taken at the captured index before the gate is left.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <param name="frozen">The range physical image owned by this transfer pass.</param>
        /// <returns>The snapshot with <see cref="ReplicaTransferOutcome.Transferred" />, or the reason nothing was captured and no hold was taken.</returns>
        /// <remarks>
        /// <para>
        /// One step under the commit gate: no write appends, commits or applies between the checks and the capture. The committer must be started
        /// on the pipeline of the target and lead its term: an elected leader holds a tenure of the term, the log is in it, and the election
        /// state says leader in it with no higher term observed; a statically led group passes the static term check. Nothing may wait to
        /// be applied, the outcomes of the log must be rebuilt, and the applied index is made durable (one flush) so the snapshot is taken
        /// at the applied index of memory. The capture itself refuses an index of zero, a copy that is not complete and an entry without a
        /// known outcome.
        /// </para>
        /// <para>
        /// Authority is not asked for: a leader whose only other live member needs the transfer cannot get authority without it. Everything
        /// captured is committed data, since the applied index never passes the commit index.
        /// </para>
        /// </remarks>
        internal async Task<(ReplicaTransferOutcome Outcome, GroupSnapshot Snapshot)> CaptureForTransferAsync(
            (IReplicaCommitPipeline Pipeline, ulong Term) target,
            IJournalDurabilityCoordinator durability,
            ReplicaTransferPin.Session pin,
            CancellationToken cancellationToken,
            ReplicaGroupEntries.Frozen? frozen = null)
        {
            ArgumentNullException.ThrowIfNull(durability);
            ArgumentNullException.ThrowIfNull(pin);
            committer.ThrowIfDisposed();
            using var guard = await committer.Gate.LockAsync(cancellationToken).ConfigureAwait(false);
            committer.ThrowIfDisposed();
            if (!committer.Registry.TryGetLog(committer.GroupId, out var log) || !ReferenceEquals(committer.RunningPipeline, target.Pipeline) || committer.Coordinator is not { } coordinator)
                return (ReplicaTransferOutcome.NotLeading, default);

            var status = await log.GetStatusAsync(cancellationToken).ConfigureAwait(false);
            var refusal = committer.LeadershipRefusal(in status, target.Term) ?? await committer.ApplyRefusalAsync(log, (coordinator, status.CommitIndex), durability, cancellationToken).ConfigureAwait(false);
            if (refusal is { } refused)
                return (refused, default);

            var capture = await log.CaptureSnapshotAsync(cancellationToken).ConfigureAwait(false);
            var outcome = CaptureOutcome(capture.Outcome);
            if (outcome != ReplicaTransferOutcome.Transferred)
                return (outcome, default);

            // The flush made the durable applied index the one of memory under the gate; anything else means an apply slipped in, and nothing is sent.
            if (capture.Snapshot.LastIncludedIndex != committer.Applier.AppliedIndex)
                return (ReplicaTransferOutcome.PendingApply, default);

            var snapshot = capture.Snapshot;

            // A closed WAL prefix can already include Activate while the catalog still routes the interval to the source.
            // The snapshot walk would omit its keys and the follower could never replay that activation.
            if (!CanTransfer(in snapshot, committer.Applier.Owners as ISlotEpochAuthority))
                return (ReplicaTransferOutcome.NotReady, default);

            if (committer.Applier.Catalog is { } catalog)
            {
                if (catalog.AttachImage(in snapshot) is not { } image)
                    return (ReplicaTransferOutcome.PendingApply, default);

                snapshot = image;
            }
            else if (committer.Registry.EntryPolicy.RangeCluster is { } cluster)
            {
                var prefix = committer.Applier.RangePrefix;
                if (prefix == null || frozen == null || snapshot.RangeImage.IsEmpty ||
                    snapshot.LastIncludedIndex != snapshot.CommitIndex || snapshot.LastIncludedTerm > target.Term ||
                    snapshot.VotingConfiguration is not { } voting || prefix.Image.Group.ToString("N") != snapshot.GroupId ||
                    !prefix.Matches(cluster, prefix.Image.Group, voting.Index, new(snapshot.LastIncludedIndex, snapshot.LastIncludedTerm)) ||
                    !await frozen.CaptureAsync(prefix, snapshot.RangeImage, cancellationToken).ConfigureAwait(false))
                    return (ReplicaTransferOutcome.NotReady, default);

                status = await log.GetStatusAsync(cancellationToken).ConfigureAwait(false);
                if (!ReferenceEquals(committer.RunningPipeline, target.Pipeline) || committer.LeadershipRefusal(in status, target.Term) != null)
                    return (ReplicaTransferOutcome.NotLeading, default);
                if (!ReferenceEquals(prefix, committer.Applier.RangePrefix) || committer.Applier.AppliedIndex != snapshot.LastIncludedIndex)
                    return (ReplicaTransferOutcome.PendingApply, default);
            }
            else if (!snapshot.RangeImage.IsEmpty)
            {
                return (ReplicaTransferOutcome.NotReady, default);
            }

            pin.Hold(snapshot.LastIncludedIndex);
            return (ReplicaTransferOutcome.Transferred, snapshot);
        }

        /// <summary>Flushes the applied index once nothing waits to be applied and the idempotency outcomes of the log are rebuilt.</summary>
        /// <param name="log">The owned group log.</param>
        /// <param name="committed">The running coordinator and the durable commit index of the log.</param>
        /// <param name="durability">The node cache journal whose frames the applies appended.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The reason the state cannot be captured yet, or <see langword="null" /> once the durable applied index is the one of memory.</returns>
        /// <remarks>
        /// Runs under the commit gate. Nothing committed may wait to be applied: the applied index of memory is the commit index of the log and of
        /// the coordinator. An uncommitted tail, such as the leader-term entry of a leadership without authority, does not wait for an apply.
        /// </remarks>
        private async Task<ReplicaTransferOutcome?> ApplyRefusalAsync(IFollowerLog log, (ReplicaCommitCoordinator Coordinator, ulong CommitIndex) committed, IJournalDurabilityCoordinator durability, CancellationToken cancellationToken)
        {
            var applied = committer.Applier.AppliedIndex;
            if (committed.CommitIndex != applied || committed.Coordinator.CommitIndex != applied)
                return ReplicaTransferOutcome.PendingApply;

            if (!log.Idempotency.OutcomesRebuilt)
                return ReplicaTransferOutcome.UnresolvedOutcome;

            await committer.Applier.FlushAsync(log, durability, cancellationToken).ConfigureAwait(false);
            return null;
        }

        /// <summary>Tells whether this committer leads the term of the follower's pipeline right now.</summary>
        /// <param name="status">The durable log status.</param>
        /// <param name="term">The term of the pipeline the follower's catch-up runs in.</param>
        /// <returns><see langword="null" /> when it leads; otherwise <see cref="ReplicaTransferOutcome.NotLeading" />.</returns>
        /// <remarks>Runs under the commit gate.</remarks>
        private ReplicaTransferOutcome? LeadershipRefusal(in FollowerLogStatus status, ulong term)
        {
            if (!committer.IsStarted)
                return ReplicaTransferOutcome.NotLeading;

            if (committer.Election is not { } election)
                return StaticLeaderTerm.TryResolve(in status, out var staticTerm) && staticTerm == term ? null : ReplicaTransferOutcome.NotLeading;

            var view = election.ReadRoute();
            var leads = (view.HasAuthority || view.LedWithoutAuthority) && view.Term == term && view.HighestObservedTerm <= term;
            return leads && status.CurrentTerm == term && committer.Tenure is { } tenure && tenure.Term == term ? null : ReplicaTransferOutcome.NotLeading;
        }
    }

    internal static bool CanTransfer(in GroupSnapshot snapshot, ISlotEpochAuthority? authority)
    {
        if (snapshot.TargetStageImage.IsEmpty)
            return true;

        if (!ReplicaTargetStageCheckpoint.TryUnpack(snapshot.TargetStageImage.Span, snapshot.GroupId, snapshot.LastIncludedIndex, snapshot.LastIncludedTerm, out var stages))
            return false;

        foreach (var stage in stages.Values)
        {
            if (!stage.IsAborted && authority?.HasPublishedActivation(stage.Intent, stage.ActivationDecisionIndex) != true)
                return false;
        }

        return true;
    }

    private static ReplicaTransferOutcome CaptureOutcome(GroupSnapshotCaptureOutcome outcome) => outcome switch
    {
        GroupSnapshotCaptureOutcome.Captured => ReplicaTransferOutcome.Transferred,
        GroupSnapshotCaptureOutcome.NotReady or GroupSnapshotCaptureOutcome.NotComplete => ReplicaTransferOutcome.NotReady,
        GroupSnapshotCaptureOutcome.NothingApplied => ReplicaTransferOutcome.NothingApplied,
        GroupSnapshotCaptureOutcome.UnresolvedOutcome => ReplicaTransferOutcome.UnresolvedOutcome,
        _ => throw new ArgumentOutOfRangeException(nameof(outcome), outcome, "Unsupported group snapshot capture outcome."),
    };
}
