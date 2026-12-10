using System;
using System.Numerics;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Cluster.Replication;

/// <summary>Builds the durable voting records for one catalog-authorized learner replacement.</summary>
internal static class ReplicaVotingChange
{
    internal static ReplicaVotingRecord? Next(CatalogLearnerAssignment learner, in FollowerLogStatus status, string leader)
    {
        return status.VotingConfiguration switch
        {
            null => null,
            { } current when learner.Proof == null || current.Index > status.CommitIndex || status.LastLogIndex != status.CommitIndex ||
                             status.CommitIndex == ulong.MaxValue || !current.CanVote(leader) => null,
            { IsJoint: true } current => Final(learner.Plan, current, in status, leader),
            { } current => Joint(learner.Plan, current, in status),
        };
    }

    private static ReplicaVotingRecord? Joint(CatalogLearnerPlan plan, ReplicaVotingRecord current, in FollowerLogStatus status)
    {
        var leaving = current.Members.IndexOf(plan.ReplacedNodeId, 0, current.Members.Length, StringComparer.Ordinal);
        if (!current.Voting.Contains(leaving) || current.CanVote(plan.CandidateNodeId))
            return null;

        var members = current.Members;
        var old = current.Voting.NewVoters;
        var incoming = members.IndexOf(plan.CandidateNodeId, 0, current.Members.Length, StringComparer.Ordinal);
        if (incoming < 0)
        {
            // A finalized replacement can leave an unused slot. Keep every active voter's index stable.
            incoming = BitOperations.TrailingZeroCount(~old);
            members = incoming < members.Length
                ? members.SetItem(incoming, plan.CandidateNodeId)
                : members.Add(plan.CandidateNodeId);
        }

        var next = (old & ~(1UL << leaving)) | (1UL << incoming);
        var voting = new ReplicaVotingConfiguration(members.Length, old, next);
        return new ReplicaVotingRecord(status.LastLogIndex + 1, status.CurrentTerm, members, in voting);
    }

    private static ReplicaVotingRecord? Final(CatalogLearnerPlan plan, ReplicaVotingRecord current, in FollowerLogStatus status, string leader)
    {
        var leaving = current.Members.IndexOf(plan.ReplacedNodeId, 0, current.Members.Length, StringComparer.Ordinal);
        var incoming = current.Members.IndexOf(plan.CandidateNodeId, 0, current.Members.Length, StringComparer.Ordinal);
        var self = current.Members.IndexOf(leader, 0, current.Members.Length, StringComparer.Ordinal);
        var next = current.Voting.NewVoters;
        if (leaving < 0 || incoming < 0 || self < 0 ||
            ((current.Voting.OldVoters & ~(1UL << leaving)) | (1UL << incoming)) != next ||
            (next & (1UL << self)) == 0)
            return null;

        var voting = new ReplicaVotingConfiguration(current.Members.Length, next, next);
        return new ReplicaVotingRecord(status.LastLogIndex + 1, status.CurrentTerm, current.Members, in voting);
    }
}
