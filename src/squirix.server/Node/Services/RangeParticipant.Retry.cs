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
    // Accessed only by the leader under the group commit gate. This throttle is not replicated state.
    private long _lastRetryInspection;
    private long _lastContinuationInspection;
    private Guid _lastContinuationAttempt;

    internal async ValueTask CollectRetriesAsync(ReplicaGroupCommitter committer, ReplicaCommitCoordinator coordinator, ReplicaMutationFactory factory,
        RangeTransferIdentity? continuation = null)
    {
        if (committer.RunningPipeline is not { VotingConfiguration: { IsJoint: false } voting, ExpiryQuorum: { } quorum } pipeline ||
            committer.Election?.ReadRoute() is not { HasAuthority: true } view || view.Term != pipeline.Term ||
            committer.Applier.ServingRangePrefix is not { } prefix || prefix.Image.Receipts.Length == 0 ||
            !prefix.Matches(_cluster, _group, voting.Index, new HandoffLogPosition(committer.Applier.AppliedIndex, view.Term)) ||
            committer.PeekNextIndex() != prefix.Image.Applied.Index + 1)
            return;

        var now = committer.Clock.GetUtcNow().UtcDateTime;
        if (continuation is { After: not null })
        {
            // A busy writer cannot consume the inspection window for a partial transfer.
            if (_lastContinuationAttempt == continuation.Attempt &&
                now.Ticks - _lastContinuationInspection is >= 0 and < TimeSpan.TicksPerSecond)
                return;
            _lastContinuationAttempt = continuation.Attempt;
            _lastContinuationInspection = now.Ticks;
        }
        else
        {
            if (now.Ticks - _lastRetryInspection is >= 0 and < TimeSpan.TicksPerSecond)
                return;
            _lastRetryInspection = now.Ticks;
        }
        long evidence = now.Ticks - PolicyOptions.RfIdempotencyClockSkewAllowance.Ticks;
        long cutoff = evidence - PolicyOptions.RfIdempotencyRetentionTicks;
        var replay = prefix.ForkReplay();
        Guid previous = Guid.Empty;
        if (continuation is { After: not null } next)
        {
            foreach (var prior in replay.Participants)
            {
                if (prior.Step is RangeTransferStep.Publish or RangeTransferStep.Retire &&
                    prior.Identity.Parent == next.Parent && prior.Identity.Plan == next.Plan &&
                    prior.Identity.SourceConfiguration == next.SourceConfiguration &&
                    prior.Identity.TargetConfiguration == next.TargetConfiguration &&
                    prior.Identity.Target == next.Target && prior.Identity.Through == next.After &&
                    RangeHandoffProof.Find(_catalog(), prior.Identity) is { Released: > 0 } proof &&
                    RangeHandoffProof.Matches(proof, prior, false))
                {
                    previous = prior.Identity.Attempt;
                    break;
                }
            }
        }

        if (cutoff < DateTime.UnixEpoch.Ticks || !RangeRetryCollection.HasEligible(prefix.Image, replay, cutoff, previous))
            return;

        try
        {
            quorum.RequireAgreement(new DateTime(evidence, DateTimeKind.Utc), now);
        }
        catch (ServerCallException error) when (error.Message == ServerOpContract.ExpirationPendingDetail)
        {
            // No time quorum. Retain all outcomes and let the normal write authority checks run.
            return;
        }

        var position = new HandoffLogPosition(prefix.Image.Applied.Index + 1, view.Term);
        var item = new RangeRetryRecord(_cluster, _group, voting.Index, position, cutoff, previous);
        var entry = new FollowerLogEntry(position.Index, position.Term, item.Encode());
        _ = await committer.CommitWithPreAppendResyncAsync(coordinator, factory.Rebuild(entry)).ConfigureAwait(false);
        if (committer.Applier.RangePrefix is not { } applied || !applied.Matches(_cluster, _group, voting.Index, position))
            throw ServerOpContract.CommitOutcomeUnknown();
    }

    internal RangeServingPrefix ApplyRetryCollection(RangeRetryRecord item, HandoffLogPosition position, GroupIdempotencyState? outcomes, bool recovering = false)
    {
        Volatile.Write(ref _applying, true);
        if (item.Cluster != _cluster || item.Group != _group || item.Position != position || _current is not { } current)
            throw new InvalidDataException("Mismatched receipt collection position.");

        var replay = current.ForkReplay();
        var image = RangeRetryCollection.Apply(current.Image, replay, item, outcomes ?? _log?.Idempotency);
        var next = new RangeServingPrefix(image, replay);
        Volatile.Write(ref _current, next);
        if (!recovering)
            Volatile.Write(ref _applying, false);
        return next;
    }
}
