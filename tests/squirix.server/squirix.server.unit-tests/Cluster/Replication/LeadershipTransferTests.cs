using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Storage.Replication;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Cluster.Replication;

/// <summary>Checks the volatile authorization for an accelerated election.</summary>
public sealed class LeadershipTransferTests : ServerUnitTestBase
{
    /// <summary>A hint that was valid when queued cannot trigger a campaign after the configuration changes in its term.</summary>
    [Test]
    public async Task ConfigChangeDiscardsQueuedHint()
    {
        var state = Following();
        var voting = ReplicaVotingConfiguration.Stable(3);
        var original = new ReplicaVotingRecord(2, 7, ["leader", "local", "third"], in voting);
        var after = new ReplicaVotingRecord(3, 7, ["leader", "local", "replacement"], in voting);
        _ = await Assert.That(state.Transfers.AcceptTransfer("leader", 7, original)).IsTrue();

        _ = await Assert.That(state.Transfers.TakeTransfer(7, after)).IsNull();
    }

    /// <summary>A busy commit gate uses up the transfer budget without restoring source authority.</summary>
    [Test]
    public async Task GateTimeoutSkipsTransfer()
    {
        var votes = new ElectionTestDoubles.ScriptedVotes(static _ => null);
        await using var scope = await ElectionTestDoubles.OpenAsync("n1", 3, votes);
        var election = ElectionTestDoubles.CreateElection(scope, ["n1", "n2", "n3"]);
        _ = await election.StepAsync(CancellationToken.None);
        scope.State.ElectableContacts.Record(2, true);
        scope.Leadership.RetireHold = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var stopping = ReplicaGroupElection.GracefulStop.StopAndTransferAsync(election);
        scope.Time.Advance(ElectionTestDoubles.Options.VoteRpcTimeout);
        await stopping;
        _ = await Assert.That(votes.TransferTargets.Count).IsEqualTo(0);
        _ = await Assert.That(scope.State.HasAuthority).IsFalse();
    }

    /// <summary>Local eligibility and a higher observed term fence the pending attempt.</summary>
    [Test]
    public async Task HigherTermAndBlockedApplyPreventCampaign()
    {
        var state = Following();
        state.ApplyBlock.Block();
        _ = await Assert.That(state.Transfers.AcceptTransfer("leader", 7)).IsFalse();
        state.ApplyBlock.Clear();
        _ = await Assert.That(state.Transfers.AcceptTransfer("leader", 7)).IsTrue();
        state.ObserveHigherTerm(8);
        _ = await Assert.That(state.Transfers.TakeTransfer(7)).IsNull();
    }

    /// <summary>Only the known source can trigger one campaign per term.</summary>
    [Test]
    public async Task KnownLeaderWakesOnlyOneCampaign()
    {
        var state = Following();
        _ = await Assert.That(state.Transfers.AcceptTransfer("other", 7)).IsFalse();
        _ = await Assert.That(state.Transfers.AcceptTransfer("leader", 6)).IsFalse();
        _ = await Assert.That(state.Transfers.AcceptTransfer("leader", 7)).IsTrue();
        _ = await Assert.That(state.Transfers.AcceptTransfer("leader", 7)).IsFalse();
        _ = await Assert.That(state.Transfers.TakeTransfer(7)).IsEqualTo("leader");
        _ = await Assert.That(state.Transfers.TakeTransfer(7)).IsNull();
        state.BecomeFollower(8, true);
        _ = await Assert.That(state.Transfers.AcceptTransfer("leader", 7)).IsFalse();
    }

    /// <summary>Recent contact still protects ordinary and mismatched pre-votes.</summary>
    [Test]
    public async Task PreVoteRequiresKnownSourceAndNextTerm()
    {
        var state = Following();
        _ = await Assert.That(state.Transfers.RefusesPreVote(null, 7, 8)).IsTrue();
        _ = await Assert.That(state.Transfers.RefusesPreVote("other", 7, 8)).IsTrue();
        _ = await Assert.That(state.Transfers.RefusesPreVote("leader", 7, 9)).IsTrue();
        _ = await Assert.That(state.Transfers.RefusesPreVote("leader", 7, 8)).IsFalse();
        state.ObserveHigherTerm(8);
        _ = await Assert.That(state.Transfers.RefusesPreVote("leader", 7, 8)).IsTrue();
    }

    /// <summary>A delayed retirement prevents emission until admission is closed and the leader has drained.</summary>
    [Test]
    public async Task RetirementFencesSingleFreshestHint()
    {
        var votes = new ElectionTestDoubles.ScriptedVotes(static _ => null);
        await using var scope = await ElectionTestDoubles.OpenAsync("n1", 3, votes);
        var election = ElectionTestDoubles.CreateElection(scope, ["n1", "n2", "n3"]);
        _ = await election.StepAsync(CancellationToken.None);
        _ = await Assert.That(scope.State.HasAuthority).IsTrue();
        scope.Leadership.MatchIndexes[2] = 3;
        scope.State.ElectableContacts.Record(1, true);
        scope.State.ElectableContacts.Record(2, true);
        var drained = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        scope.Leadership.RetireHold = drained;
        var stopping = ReplicaGroupElection.GracefulStop.StopAndTransferAsync(election);
        _ = await Assert.That(scope.State.HasAuthority).IsFalse();
        _ = await Assert.That(scope.State.GrantAuthority(scope.State.Term)).IsFalse();
        _ = await Assert.That(votes.TransferTargets.Count).IsEqualTo(0);
        await ReplicaGroupElection.GracefulStop.StopAndTransferAsync(election);
        drained.SetResult(true);
        await stopping;
        await ReplicaGroupElection.GracefulStop.StopAndTransferAsync(election);
        _ = await Assert.That(votes.TransferTargets.Count).IsEqualTo(1);
        _ = await Assert.That(votes.TransferTargets[0]).IsEqualTo("n3");
    }

    /// <summary>A slow in-flight commit may outlast one vote RPC. A newer term still forbids a hint.</summary>
    /// <param name="higherTerm">Whether the retiring node learns a higher term during the drain.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task SlowDrainRechecksTermBeforeSending(bool higherTerm)
    {
        var votes = new ElectionTestDoubles.ScriptedVotes(static _ => null);
        var options = new ElectionTimerOptions { MaxJitter = TimeSpan.Zero };
        await using var scope = await ElectionTestDoubles.OpenAsync("n1", 3, votes, options);
        var election = ElectionTestDoubles.CreateElection(scope, ["n1", "n2", "n3"]);
        _ = await election.StepAsync(CancellationToken.None);
        scope.State.ElectableContacts.Record(1, true);
        scope.State.ElectableContacts.Record(2, true);
        var drained = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        scope.Leadership.RetireHold = drained;
        var stopping = ReplicaGroupElection.GracefulStop.StopAndTransferAsync(election);
        _ = await Assert.That(stopping.IsCompleted).IsFalse();
        scope.Time.Advance(TimeSpan.FromMilliseconds(333));
        _ = await Assert.That(scope.State.HasAuthority).IsFalse();
        _ = await Assert.That(votes.TransferTargets.Count).IsEqualTo(0);
        if (higherTerm)
            scope.State.ObserveHigherTerm(scope.State.Term + 1);

        scope.Leadership.MatchIndexes[2] = 4;
        drained.SetResult(true);
        await stopping;
        _ = await Assert.That(scope.State.HasAuthority).IsFalse();
        _ = await Assert.That(votes.TransferTargets.Count).IsEqualTo(higherTerm ? 0 : 1);
        if (!higherTerm)
            _ = await Assert.That(votes.TransferTargets[0]).IsEqualTo("n3");
    }

    /// <summary>A stale step cannot consume a newer hint or authorize a pre-vote before the driver catches up.</summary>
    [Test]
    public async Task StaleStepPreservesHintUntilTermMatches()
    {
        var state = Following();
        state.ObserveLeaderContact("next", 8);
        _ = await Assert.That(state.Transfers.AcceptTransfer("leader", 8)).IsFalse();
        _ = await Assert.That(state.Transfers.AcceptTransfer("next", 9)).IsFalse();
        _ = await Assert.That(state.Transfers.AcceptTransfer("next", 8)).IsTrue();
        _ = await Assert.That(state.Transfers.RefusesPreVote("next", 8, 9)).IsTrue();
        _ = await Assert.That(state.Transfers.TakeTransfer(7)).IsNull();
        _ = await Assert.That(state.Transfers.TakeTransfer(8)).IsNull();
        state.BecomeFollower(8, false);
        _ = await Assert.That(state.Transfers.TakeTransfer(8)).IsEqualTo("next");
        _ = await Assert.That(state.Transfers.TakeTransfer(8)).IsNull();
    }

    /// <summary>Recent equally matched candidates yield one target, while expired candidates receive no hint.</summary>
    /// <param name="expired">Whether to expire both candidates before stopping the leader.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task TiedAndExpiredCandidates(bool expired)
    {
        var votes = new ElectionTestDoubles.ScriptedVotes(static _ => null);
        await using var scope = await ElectionTestDoubles.OpenAsync("n1", 3, votes);
        var election = ElectionTestDoubles.CreateElection(scope, ["n1", "n2", "n3"]);
        _ = await election.StepAsync(CancellationToken.None);
        scope.State.ElectableContacts.Record(1, true);
        scope.State.ElectableContacts.Record(2, true);
        if (expired)
            scope.Time.Advance(ElectionTestDoubles.Options.ElectionTimeout);

        await ReplicaGroupElection.GracefulStop.StopAndTransferAsync(election);
        _ = await Assert.That(votes.TransferTargets.Count).IsEqualTo(expired ? 0 : 1);
        if (!expired)
            _ = await Assert.That(votes.TransferTargets[0]).IsEqualTo("n2");
    }

    /// <summary>A durable append can precede the driver's term update. A transfer still needs a majority.</summary>
    /// <param name="stepFirst">Whether the driver sees the new term before the hint arrives.</param>
    /// <param name="quorum">Whether the other voters grant the campaign.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(true, true)]
    [Arguments(false, true)]
    [Arguments(false, false)]
    public async Task TransferAfterAppendRequiresQuorum(bool stepFirst, bool quorum, CancellationToken token)
    {
        var votes = new ElectionTestDoubles.ScriptedVotes(call => new FollowerLogVoteResult(quorum, string.Empty, call.PreVote ? 2UL : call.Term));
        await using var scope = await ElectionTestDoubles.OpenAsync("n2", 3, votes);
        _ = await scope.Log.ObserveTermAsync(1, token);
        var election = ElectionTestDoubles.CreateElection(scope, ["n2", "n1", "n3"]);
        _ = await election.StepAsync(token);
        var append = await scope.Log.AppendAsync(new FollowerLogAppendRequest("n2", 2, 0, 0, 0, new FollowerLogEntry[] { new(1, 2, new byte[] { 1 }) }), token);
        _ = await Assert.That(append.Success).IsTrue();
        scope.State.ObserveLeaderContact("n2", append.CurrentTerm);
        if (stepFirst)
            _ = await election.StepAsync(token);

        _ = await Assert.That(scope.State.Term).IsEqualTo(stepFirst ? 2UL : 1UL);
        _ = await Assert.That(scope.State.Transfers.AcceptTransfer("n2", 2)).IsTrue();
        _ = await Assert.That(scope.State.Transfers.AcceptTransfer("n2", 2)).IsFalse();
        _ = await Assert.That(scope.State.Term).IsEqualTo(stepFirst ? 2UL : 1UL);
        _ = await Assert.That(scope.State.HasAuthority).IsFalse();
        var outcome = await election.StepAsync(token);
        _ = await Assert.That(outcome.TransferSourceTerm).IsEqualTo(2UL);
        _ = await Assert.That(outcome.Event).IsEqualTo(quorum ? ElectionEvent.Authorized : ElectionEvent.PreVoteLost);
        _ = await Assert.That(scope.State.HasAuthority).IsEqualTo(quorum);
        _ = await Assert.That((await scope.Log.GetStatusAsync(token)).CurrentTerm).IsEqualTo(quorum ? 3UL : 2UL);
    }

    private static ReplicaGroupState Following()
    {
        var state = new ReplicaGroupState(3, new ElectionTimerOptions { ElectionTimeout = TimeSpan.FromMinutes(1) }, TimeProvider.System);
        state.SetElectionDriven(true);
        state.BecomeFollower(7, false);
        state.ObserveLeaderContact("leader", 7);
        state.ApplyBlock.Assess();
        return state;
    }
}
