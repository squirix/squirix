using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Errors;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Node.Services;

/// <summary>Decide unused capacity only after a quorum read and under the same gate as ordinary charges.</summary>
internal static class RangeGrantParticipantDriver
{
    internal static async Task<RangeGrantResult> AdvanceAsync(
        ReplicaGroupCommitter leader, Guid cluster, RangeGrantDecision proof, CancellationToken token)
    {
        var group = proof.NextGroup;
        var configuration = group == proof.Intent.Donor ? proof.Intent.DonorConfiguration : proof.Intent.RecipientConfiguration;
        if (leader.Registry.EntryPolicy.RangeCluster != cluster || leader.Applier.ReplicaGroup != group ||
            leader.Applier.RangeParticipant is not RangeParticipant participant || leader.Election == null ||
            leader.RunningPipeline is not { VotingConfiguration: { IsJoint: false } voting } pipeline ||
            voting.Index != configuration || proof.Released != null)
            throw ServerOpContract.SlotTransferInProgress();

        await leader.WaitForLocalRecoveryAsync(token).ConfigureAwait(false);
        await leader.ConfirmReadAsync(token).ConfigureAwait(false);
        using var recovery = await leader.CatchUpGate.LockAsync(token).ConfigureAwait(false);
        using var guard = await leader.Gate.LockAsync(token).ConfigureAwait(false);
        var (coordinator, factory) = await leader.EnsureStartedAsync(true, token).ConfigureAwait(false);
        var stamp = new HandoffLogPosition(leader.PeekNextIndex(), pipeline.Term);
        if (!Current() || leader.Applier.ServingRangePrefix is not { } prefix ||
            stamp.Index != leader.Applier.AppliedIndex + 1 ||
            !prefix.Matches(cluster, group, configuration, new HandoffLogPosition(stamp.Index - 1, stamp.Term)) ||
            !participant.CurrentGrant(proof, prefix) || !prefix.CanReconfigure(stamp.Index - 1, configuration))
            throw ServerOpContract.SlotTransferInProgress();

        if (RangeGrantEffects.Result(prefix.Image, proof) is { } prior)
            return prior;

        var command = RangeGrantEffects.Prepare(prefix.Image, proof, stamp);
        _ = RangeGrantEffects.Apply(prefix, command);
        var entry = new FollowerLogEntry(stamp.Index, stamp.Term, command.Encode());
        _ = await leader.CommitWithPreAppendResyncAsync(coordinator, factory.Rebuild(entry)).ConfigureAwait(false);
        if (!Current() || leader.Applier.ServingRangePrefix is not { } applied ||
            !applied.Matches(cluster, group, configuration, stamp) ||
            RangeGrantEffects.Result(applied.Image, proof) is not { } result ||
            result.Position != stamp || result.Refused != command.Refused)
            throw ServerOpContract.CommitOutcomeUnknown();

        pipeline.Heartbeat(true);
        return result;

        bool Current() => ReferenceEquals(pipeline, leader.RunningPipeline) &&
            leader.Election?.ReadRoute() is { HasAuthority: true } view && view.Term == pipeline.Term;
    }
}
