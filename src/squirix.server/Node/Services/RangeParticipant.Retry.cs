using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Errors;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Node.Services;

internal sealed partial class RangeParticipant
{
    /// <summary>Accessed only by the leader under the group commit gate. This throttle is not replicated state.</summary>
    private long _lastRetryInspection;
    private long _lastContinuationInspection;
    private Guid _lastContinuationAttempt;

    internal static class Retry
    {
        internal static async ValueTask CollectRetriesAsync(
            RangeParticipant owner,
            ReplicaGroupCommitter committer,
            ReplicaCommitCoordinator coordinator,
            ReplicaMutationFactory factory,
            RangeTransferIdentity? continuation = null)
        {
            if (committer.RunningPipeline is not { VotingConfiguration: { IsJoint: false } voting, ExpiryQuorum: { } quorum } pipeline ||
                committer.Election?.ReadRoute() is not { HasAuthority: true } view || view.Term != pipeline.Term ||
                committer.Applier.ServingRangePrefix is not { } prefix || prefix.Image.Receipts.Length == 0 ||
                !prefix.Matches(owner._cluster, owner._group, voting.Index, new HandoffLogPosition(committer.Applier.AppliedIndex, view.Term)) ||
                committer.PeekNextIndex() != prefix.Image.Applied.Index + 1)
                return;

            var now = committer.Clock.GetUtcNow().UtcDateTime;

            // A busy writer cannot consume the inspection window for a partial transfer.
            if (continuation is { After: not null })
            {
                if (owner._lastContinuationAttempt == continuation.Attempt && Recent(owner._lastContinuationInspection, now.Ticks))
                    return;
                owner._lastContinuationAttempt = continuation.Attempt;
                owner._lastContinuationInspection = now.Ticks;
            }
            else
            {
                if (Recent(owner._lastRetryInspection, now.Ticks))
                    return;
                owner._lastRetryInspection = now.Ticks;
            }

            var evidence = now.Ticks - PolicyOptions.RfIdempotencyClockSkewAllowance.Ticks;
            var cutoff = evidence - PolicyOptions.RfIdempotencyRetentionTicks;
            var replay = prefix.ForkReplay();
            var previous = PreviousAttempt(owner, continuation, replay);

            // A transfer may need capacity immediately, including for its first chunk.
            RangeReceiptBudget? ordinaryWrite = continuation is null ? prefix.Used : null;
            if (cutoff < DateTime.UnixEpoch.Ticks || !RangeRetryCollection.HasEligible(prefix.Image, replay, cutoff, previous, ordinaryWrite))
                return;

            try
            {
                quorum.RequireAgreement(new DateTime(evidence, DateTimeKind.Utc), now);
            }
            catch (ServerCallException error) when (string.Equals(error.Message, ServerOpContract.ExpirationPendingDetail, StringComparison.Ordinal))
            {
                // No time quorum. Retain all outcomes and let the normal write authority checks run.
                return;
            }

            var position = new HandoffLogPosition(prefix.Image.Applied.Index + 1, view.Term);
            var item = new RangeRetryRecord(owner._cluster, owner._group, voting.Index, position, cutoff, previous);
            var entry = new FollowerLogEntry(position.Index, position.Term, item.Encode());
            _ = await committer.CommitWithPreAppendResyncAsync(coordinator, factory.Rebuild(entry)).ConfigureAwait(false);
            if (committer.Applier.RangePrefix is not { } applied || !applied.Matches(owner._cluster, owner._group, voting.Index, position))
                throw ServerOpContract.CommitOutcomeUnknown();
        }

        internal static RangeServingPrefix ApplyRetryCollection(RangeParticipant owner, RangeRetryRecord item, HandoffLogPosition position, GroupIdempotencyState? outcomes, bool recovering = false)
        {
            Volatile.Write(ref owner._applying, true);
            if (item.Cluster != owner._cluster || item.Group != owner._group || item.Position != position || owner._current is not { } current)
                throw new InvalidDataException("Mismatched receipt collection position.");

            var replay = current.ForkReplay();
            var image = RangeRetryCollection.Apply(current.Image, replay, item, outcomes ?? owner._log?.Idempotency);
            var next = new RangeServingPrefix(image, replay);
            Volatile.Write(ref owner._current, next);
            if (!recovering)
                Volatile.Write(ref owner._applying, false);
            return next;
        }

        private static bool Recent(long previous, long now) => now - previous is >= 0 and < TimeSpan.TicksPerSecond;

        private static Guid PreviousAttempt(RangeParticipant owner, RangeTransferIdentity? continuation, RangeTransferReplay replay)
        {
            var previous = Guid.Empty;
            if (continuation is { After: not null } next)
            {
                foreach (var prior in replay.Participants)
                {
                    if (prior.Step is RangeTransferStep.Publish or RangeTransferStep.Retire &&
                        prior.Identity.Parent == next.Parent && prior.Identity.Plan == next.Plan &&
                        prior.Identity.SourceConfiguration == next.SourceConfiguration &&
                        prior.Identity.TargetConfiguration == next.TargetConfiguration &&
                        prior.Identity.Target == next.Target && prior.Identity.Through == next.After &&
                        RangeHandoffProof.Find(owner._catalog(), prior.Identity) is { Released: > 0 } proof &&
                        RangeHandoffProof.Matches(proof, prior, false))
                    {
                        previous = prior.Identity.Attempt;
                        break;
                    }
                }
            }

            return previous;
        }
    }
}
