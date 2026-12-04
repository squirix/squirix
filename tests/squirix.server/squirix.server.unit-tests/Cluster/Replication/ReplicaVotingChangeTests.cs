using System;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Storage.Replication;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Cluster.Replication;

/// <summary>Verifies sequential voter changes fit the same RF5 coordinator.</summary>
public sealed class ReplicaVotingChangeTests
{
    /// <summary>A second joint configuration keeps the old quorum and fits the available slots.</summary>
    /// <param name="candidate">An admitted candidate for the second replacement.</param>
    [Test]
    [Arguments("g")]
    [Arguments("c")]
    public async Task NextChangeReusesRetiredSlot(string candidate)
    {
        const ulong oldVoters = 0b111011;
        const ulong newVoters = 0b101111;
        var stable = new ReplicaVotingConfiguration(6, oldVoters, oldVoters);
        var previous = new ReplicaVotingRecord(7, 3, ["a", "b", "c", "d", "e", "f"], in stable);
        var group = Guid.NewGuid();
        var operation = Guid.NewGuid();
        var plan = new CatalogLearnerPlan(operation, group, candidate, "e");
        var learner = new CatalogLearnerAssignment(plan, 8, new CatalogLearnerProof(group, operation, 4, 8), 9);
        var status = new FollowerLogStatus(group.ToString("N"), default, 1, 4, "a", 9, 4, 9, 9, FollowerLogReadiness.Ready, GroupMemberState.Complete)
        {
            VotingConfiguration = previous,
        };

        var next = ReplicaVotingChange.Next(learner, in status, "a");
        _ = await Assert.That(next).IsNotNull();
        _ = await Assert.That(next!.Voting.SlotCount).IsEqualTo(6);
        _ = await Assert.That(next.Voting.OldVoters).IsEqualTo(oldVoters);
        _ = await Assert.That(next.Voting.NewVoters).IsEqualTo(newVoters);
        _ = await Assert.That(next.Members[2]).IsEqualTo(candidate);
        _ = await Assert.That(next.Follows(previous, status.CommitIndex)).IsTrue();

        var committed = status with { LastLogIndex = next.Index, CommitIndex = next.Index, VotingConfiguration = next };
        var final = ReplicaVotingChange.Next(learner, in committed, "a");
        _ = await Assert.That(final).IsNotNull();
        _ = await Assert.That(final!.Follows(next, committed.CommitIndex)).IsTrue();
        _ = await Assert.That(final.IsJoint).IsFalse();
        _ = await Assert.That(final.CanVote(candidate)).IsTrue();
        _ = await Assert.That(final.CanVote("e")).IsFalse();
    }
}
