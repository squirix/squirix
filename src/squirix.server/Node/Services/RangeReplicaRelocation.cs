using System;
using System.Collections.Immutable;
using System.Numerics;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Storage.Replication;
using static Squirix.Server.ClusterRuntime.Dynamic.RangeReplicaRelocationState;

namespace Squirix.Server.Node.Services;

/// <summary>One catalog proposal per observation. Catch-up and joint consensus remain owned by the replication pipeline.</summary>
internal static class RangeReplicaRelocation
{
    /// <summary>
    /// One authenticated response per expected final voter, indexed in FinalVoters order.
    /// The old voter, learner progress and joint records never contribute to this majority.
    /// </summary>
    /// <param name="placement">The proposed placement.</param>
    /// <param name="replies">The participant responses.</param>
    /// <returns>The confirmed learner promotion, if any.</returns>
    internal static CatalogLearnerPromotion? Confirm(CatalogGroupPlacement placement, ReadOnlySpan<ReplicaMemberStatus?> replies)
    {
        if (placement.Learner is not { Proof: not null } learner)
            return null;

        var voters = FinalVoters(placement);
        if (voters.Length != replies.Length)
            return null;

        var leader = FindLeader(replies, out var highest);

        if (leader is not { CommittedVoting: { IsJoint: false } final } active || active.Term != highest || highest < final.Term ||
            BitOperations.PopCount(final.Voting.NewVoters) != voters.Length)
            return null;

        var matching = 0;
        for (var i = 0; i < voters.Length; i++)
        {
            if (!final.CanVote(voters[i]))
                return null;
            if (replies[i] is not { } status)
                continue;
            if (Matches(in status, final, highest))
                matching++;
            else if (Conflicts(in status, final))
                return null;
        }

        var promotion = new CatalogLearnerPromotion(learner.Plan.GroupId, learner.Plan.OperationId, final.Index, final.Term);
        var confirmed = matching > voters.Length / 2 && promotion.Matches(learner) && (learner.Promotion == null || learner.Promotion == promotion);
        return confirmed ? promotion : null;
    }

    internal static ImmutableArray<string> FinalVoters(CatalogGroupPlacement placement)
    {
        var voters = placement.EffectiveVoters;
        return placement.Learner is { Promotion: null } learner ? voters.Replace(learner.Plan.ReplacedNodeId, learner.Plan.CandidateNodeId, StringComparer.Ordinal) : voters;
    }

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
                return Proposal(new RangePlacementIntentCommand(state.Revision, intent, AssignReplica: true));
            case Step.Withdraw:
                return Proposal(new RangePlacementIntentCommand(state.Revision, intent, true));
            case Step.Publish:
            case Step.Confirm:
                var placement = state.Groups!.FindPlacement(intent.Group)!;
                var observed = await observer(placement, token).ConfigureAwait(false);
                token.ThrowIfCancellationRequested();
                if (observed?.Matches(placement.Learner!) != true)
                    return null;

                if (step == Step.Publish)
                {
                    // A final data quorum can outlive the newly promoted voter. Its committed proof
                    // also unblocks publication if the original coordinator lost the promotion reply.
                    return new CatalogLogCommand(
                        CatalogLogCommand.RangeVersion,
                        state.ClusterId,
                        0,
                        0,
                        CatalogOperation.LearnerPromoted,
                        null,
                        null,
                        null,
                        LearnerPromotion: observed);
                }

                return CanClose(state, intent, observed) ? Proposal(new RangePlacementIntentCommand(state.Revision, intent, true, Promoted: observed)) : null;
            case Step.Wait:
            default:
                return null;
        }

        CatalogLogCommand Proposal(RangePlacementIntentCommand command)
        {
            return new CatalogLogCommand(CatalogLogCommand.RangeVersion, state.ClusterId, 0, 0, CatalogOperation.PlacementIntent, null, null, null, Intent: command);
        }
    }

    private static bool Conflicts(in ReplicaMemberStatus status, ReplicaVotingRecord final) =>
        status.Leads || (status.CommittedVoting is { } known && known.Index >= final.Index && !final.SameConfiguration(known));

    private static ReplicaMemberStatus? FindLeader(ReadOnlySpan<ReplicaMemberStatus?> replies, out ulong highest)
    {
        highest = 0;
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

        return leader;
    }

    private static bool Matches(in ReplicaMemberStatus status, ReplicaVotingRecord final, ulong highest) => status is { Ready: true, MemberState: GroupMemberState.Complete } &&
                                                                                                            status.Term == highest && status.CommittedVoting is { } voting &&
                                                                                                            final.SameConfiguration(voting) && status.CommitIndex >= final.Index &&
                                                                                                            status.LastLogIndex >= status.CommitIndex;
}
