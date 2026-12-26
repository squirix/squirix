using System;
using System.Runtime.InteropServices;
using System.Threading.Tasks;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.ProtocolModel.Tests;

public sealed class ProtocolModelEngineTests
{
    private const int ClusterSize = 3;
    private const int FirstMessageId = 1;
    private const int HigherTerm = 2;
    private const int NewerTermNodeId = 1;
    private const int NoVote = -1;
    private const int ReadIndexInRound = 1;
    private const int ReceiverId = 0;
    private const int ReceiverTerm = 1;
    private const int SenderId = 1;

    private const int StaleLeaderId = 0;
    private const int ThirdNodeId = 2;

    private static readonly LogEntry[] SingleEntryLog = [new(1, 1)];

    [Test]
    public async Task ExplorerRejectsBrokenVoteRule()
    {
        var result = SmallElectionResults.BrokenVote;
        var violation = await Assert.That(result.Violation).IsNotNull();
        _ = await Assert.That(violation.Invariant).IsEqualTo("ElectionSafety");
    }

    [Test]
    public async Task FingerprintIsLabelInvariantForVoteMasks()
    {
        var state = ClusterState.CreateInitial(3).WithNodes(
        [
            new NodeState(0, NodeRole.Leader, 1, 0, SingleEntryLog, NodeRuntime.Create(1, 1, 0b110, 0, 0, false), false),
            new NodeState(1, NodeRole.Follower, 1, 0, SingleEntryLog, NodeRuntime.Create(1, 1, 0, 0, 0, false), false),
            new NodeState(2, NodeRole.Follower, 1, 0, SingleEntryLog, NodeRuntime.Create(1, 1, 0, 0, 0, false), false),
        ]);

        // Same cluster with replica ids rotated 0->1, 1->2, 2->0.
        var rotated = ClusterState.CreateInitial(3).WithNodes(
        [
            new NodeState(0, NodeRole.Follower, 1, 1, SingleEntryLog, NodeRuntime.Create(1, 1, 0, 0, 0, false), false),
            new NodeState(1, NodeRole.Leader, 1, 1, SingleEntryLog, NodeRuntime.Create(1, 1, 0b101, 0, 0, false), false),
            new NodeState(2, NodeRole.Follower, 1, 1, SingleEntryLog, NodeRuntime.Create(1, 1, 0, 0, 0, false), false),
        ]);

        _ = await Assert.That(rotated.Fingerprint(true)).IsEqualTo(state.Fingerprint(true), StringComparer.Ordinal);
        _ = await Assert.That(rotated.Fingerprint(false)).IsNotEqualTo(state.Fingerprint(false), StringComparer.Ordinal);
    }

    [Test]
    public Task HigherTermAppendReplyStepsDown()
    {
        var reply = MessagePayload.AppendResponse(SenderId, ReceiverId, HigherTerm, 1, 1, false, 0);
        var delivered = DeliverSingleReply(NodeRole.Follower, 0, in reply);

        return AssertSteppedDownAsync(delivered);
    }

    [Test]
    public Task HigherTermReadReplyDeposesLeader()
    {
        var reply = MessagePayload.ReadResponse(SenderId, ReceiverId, HigherTerm, true, ReadIndexInRound);
        var delivered = DeliverSingleReply(NodeRole.Leader, ReadIndexInRound, in reply);

        return AssertSteppedDownAsync(delivered);
    }

    [Test]
    public async Task ReducedAndUnreducedSearchAgree()
    {
        var reduced = SmallElectionResults.Sound;
        var unreduced = ExploreRunner.Run(ExploreProfile.SmallElection(false), BrokenMode.None);

        _ = await Assert.That(reduced.Violation).IsNull();
        _ = await Assert.That(unreduced.Violation).IsNull();
        _ = await Assert.That(reduced.FixedPointReached).IsTrue();
        _ = await Assert.That(unreduced.FixedPointReached).IsTrue();
        _ = await Assert.That(unreduced.StatesVisited >= reduced.StatesVisited).IsTrue();

        var brokenReduced = SmallElectionResults.BrokenVote;
        var brokenUnreduced = ExploreRunner.Run(ExploreProfile.SmallElection(false), BrokenMode.Vote);
        var reducedViolation = await Assert.That(brokenReduced.Violation).IsNotNull();
        var unreducedViolation = await Assert.That(brokenUnreduced.Violation).IsNotNull();
        _ = await Assert.That(unreducedViolation.Invariant).IsEqualTo(reducedViolation.Invariant);
    }

    /// <summary>
    /// A leader that commits on a late acknowledgement leaves a node of a newer term at its own commit index, whatever role that node has: a
    /// commit index rises only through the node's own leader rule or a repair.
    /// </summary>
    /// <param name="newerTermIsLeader">Whether the newer-term node is a leader; otherwise it is a candidate.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task StaleLeaderCommitLeavesNewerTermNode(bool newerTermIsLeader)
    {
        var ack = MessagePayload.AppendResponse(NewerTermNodeId, StaleLeaderId, ReceiverTerm, 1, 1, true, 1);
        var state = ClusterState.CreateInitial(ClusterSize).WithNodes(
        [
            new NodeState(StaleLeaderId, NodeRole.Leader, ReceiverTerm, StaleLeaderId, SingleEntryLog, NodeRuntime.Create(0, 0, 0b110, 0, 0, false), false),
            new NodeState(
                NewerTermNodeId,
                newerTermIsLeader ? NodeRole.Leader : NodeRole.Candidate,
                HigherTerm,
                NewerTermNodeId,
                SingleEntryLog,
                NodeRuntime.Create(0, 0, 0b110, 0, 0, false),
                false),
            new NodeState(ThirdNodeId, NodeRole.Follower, ReceiverTerm, NoVote, [], in NodeRuntime.Initial, false),
        ]).WithMessages([new InFlightMessage(FirstMessageId, in ack)], FirstMessageId + 1);

        var committing = 0;
        foreach (var successor in ExploreRunner.NextStates(state, ExploreProfile.SmallCommit(), BrokenMode.None))
        {
            if (successor.Nodes[StaleLeaderId].CommitIndex != 1)
                continue;

            committing++;
            _ = await Assert.That(successor.Nodes[NewerTermNodeId].CommitIndex).IsEqualTo(0);
            _ = await Assert.That(successor.Nodes[NewerTermNodeId].CurrentTerm).IsEqualTo(HigherTerm);
        }

        _ = await Assert.That(committing).IsGreaterThan(0);
    }

    [Test]
    public async Task TraceFingerprintPrefixesRawFingerprint()
    {
        var state = ClusterState.CreateInitial(3).WithNodes(
        [
            new NodeState(0, NodeRole.Leader, 1, 0, SingleEntryLog, NodeRuntime.Create(1, 1, 0b110, 0, 0, false), false),
            new NodeState(1, NodeRole.Follower, 1, 0, SingleEntryLog, NodeRuntime.Create(1, 1, 0, 0, 0, false), false),
            new NodeState(2, NodeRole.Follower, 1, -1, [], NodeRuntime.Create(0, 0, 0, 0, 0, false), true),
        ]);

        const string expected = "0#C1@1:1;#0,2,1,0,1,1,1,6,0,0,0,0,0,0,-1,[1@1]|0|0;1,0,1,0,1,1,1,0,0,0,0,0,0,0,-1,[1@1]|0|0;2,0,1,-1,0,0,0,0,0,0,0,0,1,0,-1,[]|0|0;E1@0;";
        _ = await Assert.That(state.Fingerprint(false)).IsEqualTo(expected, StringComparer.Ordinal);
        _ = await Assert.That(state.TraceFingerprint(12)).IsEqualTo("12:" + expected, StringComparer.Ordinal);
    }

    [Test]
    public async Task UnseededReplyKeepsTerm()
    {
        var append = MessagePayload.AppendResponse(SenderId, ReceiverId, HigherTerm, 1, 1, false, 0);
        var read = MessagePayload.ReadResponse(SenderId, ReceiverId, HigherTerm, true, ReadIndexInRound);

        _ = await Assert.That(CountConsumingSuccessorsThatKeepTerm(in append)).IsGreaterThan(0);
        _ = await Assert.That(CountConsumingSuccessorsThatKeepTerm(in read)).IsGreaterThan(0);
    }

    private static async Task AssertSteppedDownAsync(ClusterState delivered)
    {
        var receiver = delivered.Nodes[ReceiverId];
        _ = await Assert.That(receiver.CurrentTerm).IsEqualTo(HigherTerm);
        _ = await Assert.That(receiver.Role).IsEqualTo(NodeRole.Follower);
        _ = await Assert.That(receiver.VotedFor).IsEqualTo(NoVote);
        _ = await Assert.That(receiver.ReadIndex).IsEqualTo(0);
    }

    private static int CountConsumingSuccessorsThatKeepTerm(in MessagePayload reply)
    {
        var state = ReplyState(NodeRole.Follower, 0, true, in reply);
        var successors = ExploreRunner.NextStates(state, ExploreProfile.SmallRead(), BrokenMode.None);
        var consuming = 0;
        foreach (var successor in CollectionsMarshal.AsSpan(successors))
        {
            if (successor.Messages.Count != 0)
                continue;

            var receiver = successor.Nodes[ReceiverId];
            if (receiver.CurrentTerm != ReceiverTerm || !receiver.Unseeded)
                throw new InvalidOperationException("An unseeded receiver adopted a term from a reply.");

            consuming++;
        }

        return consuming;
    }

    private static ClusterState DeliverSingleReply(NodeRole receiverRole, int readIndex, in MessagePayload reply)
    {
        var state = ReplyState(receiverRole, readIndex, false, in reply);
        var successors = ExploreRunner.NextStates(state, ExploreProfile.SmallRead(), BrokenMode.None);
        ClusterState? consumed = null;
        var consumedCount = 0;
        foreach (var successor in CollectionsMarshal.AsSpan(successors))
        {
            if (successor.Messages.Count != 0 || successor.Nodes[ReceiverId].CurrentTerm != HigherTerm)
                continue;

            consumed = successor;
            consumedCount++;
        }

        return consumedCount == 1 ? consumed! : throw new InvalidOperationException("Expected exactly one delivery successor.");
    }

    private static ClusterState ReplyState(NodeRole receiverRole, int readIndex, bool unseeded, in MessagePayload reply)
    {
        var runtime = NodeRuntime.Create(1, 1, 0, readIndex, 0, false);
        return ClusterState.CreateInitial(3).WithNodes(
        [
            new NodeState(ReceiverId, receiverRole, ReceiverTerm, ReceiverId, SingleEntryLog, in runtime, unseeded),
            new NodeState(SenderId, NodeRole.Follower, HigherTerm, NoVote, SingleEntryLog, NodeRuntime.Create(1, 1, 0, 0, 0, false), false),
            new NodeState(2, NodeRole.Follower, ReceiverTerm, NoVote, SingleEntryLog, NodeRuntime.Create(1, 1, 0, 0, 0, false), false),
        ]).WithMessages([new InFlightMessage(FirstMessageId, in reply)], FirstMessageId + 1);
    }
}
