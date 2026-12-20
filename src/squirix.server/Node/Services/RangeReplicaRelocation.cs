using System;
using System.Collections.Immutable;
using System.Numerics;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Storage.Replication;
using static Squirix.Server.Cluster.Dynamic.RangeReplicaRelocationState;

namespace Squirix.Server.Node.Services;

/// <summary>One catalog proposal per observation. Catch-up and joint consensus remain owned by the replication pipeline.</summary>
internal static class RangeReplicaRelocation
{
    internal static async Task<CatalogLogCommand?> NextAsync(
        CatalogCheckpoint state,
        RangePlacementIntent intent,
        Func<CatalogGroupPlacement, CancellationToken, Task<CatalogLearnerPromotion?>> observer,
        CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        var step = Resolve(state, intent);
        switch (step)
        {
            case Step.Assign:
                return Proposal(new(state.Revision, intent, AssignReplica: true));
            case Step.Withdraw:
                return Proposal(new(state.Revision, intent, Complete: true));
            case Step.Publish:
            case Step.Confirm:
                var placement = state.Groups!.FindPlacement(intent.Group)!;
                var observed = await observer(placement, token).ConfigureAwait(false);
                token.ThrowIfCancellationRequested();
                if (observed == null || !observed.Matches(placement.Learner!))
                    return null;

                if (step == Step.Publish)
                {
                    // A final data quorum can outlive the newly promoted voter. Its committed proof
                    // also unblocks publication if the original coordinator lost the promotion reply.
                    return new CatalogLogCommand(CatalogLogCommand.RangeVersion, state.ClusterId, 0, 0,
                        CatalogOperation.LearnerPromoted, null, null, null, LearnerPromotion: observed);
                }

                return CanClose(state, intent, observed)
                    ? Proposal(new(state.Revision, intent, Complete: true, Promoted: observed))
                    : null;
            default:
                return null;
        }

        CatalogLogCommand Proposal(RangePlacementIntentCommand command) =>
            new(CatalogLogCommand.RangeVersion, state.ClusterId, 0, 0,
                CatalogOperation.PlacementIntent, null, null, null, Intent: command);
    }

    internal static ImmutableArray<string> FinalVoters(CatalogGroupPlacement placement)
    {
        var voters = placement.EffectiveVoters;
        return placement.Learner is { Promotion: null } learner
            ? voters.Replace(learner.Plan.ReplacedNodeId, learner.Plan.CandidateNodeId)
            : voters;
    }

    // One authenticated response per expected final voter, indexed in FinalVoters order.
    // The old voter, learner progress and joint records never contribute to this majority.
    internal static CatalogLearnerPromotion? Confirm(CatalogGroupPlacement placement, ReadOnlySpan<ReplicaMemberStatus?> replies)
    {
        if (placement.Learner is not { Proof: not null } learner)
            return null;

        var voters = FinalVoters(placement);
        if (voters.Length != replies.Length)
            return null;

        ulong highest = 0;
        ReplicaMemberStatus? leader = null;
        foreach (var reply in replies)
        {
            if (reply is not { } status)
                continue;
            highest = Math.Max(highest, status.Term);
            if (!status.Leads)
                continue;
            if (leader != null)
                return null;
            leader = status;
        }

        if (leader is not { CommittedVoting: { IsJoint: false } final } active || active.Term != highest ||
            highest < final.Term || BitOperations.PopCount(final.Voting.NewVoters) != voters.Length)
            return null;

        int matching = 0;
        for (int i = 0; i < voters.Length; i++)
        {
            if (!final.CanVote(voters[i]))
                return null;
            if (replies[i] is not { } status)
                continue;
            if (status.Ready && status.MemberState == GroupMemberState.Complete && status.Term == highest &&
                status.CommittedVoting is { } voting && final.SameConfiguration(voting) &&
                status.CommitIndex >= final.Index && status.LastLogIndex >= status.CommitIndex)
                matching++;
            else if (status.Leads || status.CommittedVoting is { } known && known.Index >= final.Index && !final.SameConfiguration(known))
                return null;
        }

        var promotion = new CatalogLearnerPromotion(learner.Plan.GroupId, learner.Plan.OperationId, final.Index, final.Term);
        return matching > voters.Length / 2 && promotion.Matches(learner) &&
            (learner.Promotion == null || learner.Promotion == promotion) ? promotion : null;
    }
}
