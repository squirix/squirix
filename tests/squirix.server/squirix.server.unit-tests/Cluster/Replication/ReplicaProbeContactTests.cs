using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Storage.Replication;
using Squirix.Testing;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.UnitTests.Cluster.Replication.ReadinessProbePeers;

namespace Squirix.Server.UnitTests.Cluster.Replication;

/// <summary>Election state changes caused by follower replies to log matching probes.</summary>
[Immutable]
public sealed class ReplicaProbeContactTests
{
    /// <summary>An already received probe reply ages while the round waits for a different replica.</summary>
    [Test]
    public async Task FastProbeContactExpiresDuringRound()
    {
        var time = new FakeTimeProvider();
        var options = new ElectionTimerOptions { ElectionTimeout = TimeSpan.FromMilliseconds(500), JitterSeed = 5UL };
        var state = new ReplicaGroupState(3, options, time);
        state.SetElectionDriven(true);
        _ = state.BecomeLeader(1UL);
        time.Advance(options.ElectionTimeout);
        var followers = new ScriptedFollowers();
        followers.Answer("n2", new FollowerLogAppendResult(false, RefusalCodes.LogMismatch, 1, 2));
        var slow = followers.Hang("n3");

        var pending = ProbeAsync(followers, [false, true, true], int.MaxValue, CancellationToken.None, state);
        var contactWhileWaiting = state.HasQuorumContact(0, options.ElectionTimeout);
        time.Advance(options.ElectionTimeout);
        slow.SetResult(new FollowerLogAppendResult(false, RefusalCodes.NotReady, 1, 0));
        _ = await pending;

        _ = await Assert.That((contactWhileWaiting, state.HasQuorumContact(0, options.ElectionTimeout))).IsEqualTo((true, false));
    }

    /// <summary>An incomplete follower can renew contact only for a probe whose term is at least the follower's term.</summary>
    /// <param name="replyTerm">The durable term returned by the follower.</param>
    /// <param name="expectedContact">Whether the probe should renew contact.</param>
    [Test]
    [Arguments(1UL, true)]
    [Arguments(2UL, false)]
    public async Task IncompleteProbeHonorsReplyTerm(ulong replyTerm, bool expectedContact)
    {
        var time = new FakeTimeProvider();
        var options = new ElectionTimerOptions { ElectionTimeout = TimeSpan.FromMilliseconds(500), JitterSeed = 5UL };
        var state = new ReplicaGroupState(3, options, time);
        state.SetElectionDriven(true);
        _ = state.BecomeLeader(1UL);
        time.Advance(options.ElectionTimeout);
        var followers = new ScriptedFollowers();
        followers.Answer("n2", new FollowerLogAppendResult(false, RefusalCodes.Incomplete, replyTerm, 0));

        var results = await ProbeAsync(followers, [false, true, false], 1, CancellationToken.None, state);

        _ = await Assert.That((results[1].Kind, state.HasQuorumContact(0, options.ElectionTimeout))).IsEqualTo((ReplicaProbeKind.Incomplete, expectedContact));
    }

    /// <summary>A retired voter gets no RPC even when a live follower still needs verification.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task FinalizedProbeSkipsDepartedMember(CancellationToken token)
    {
        var voting = new ReplicaVotingConfiguration(4, 0b1011, 0b1011);
        var record = new ReplicaVotingRecord(3, 2, ["n1", "n2", "n3", "n4"], in voting);
        var eligibility = new ReplicaEligibility(record);
        var leader = new FollowerLogStatus(GroupId, Fingerprint, 1, 2, string.Empty, 4, 2, 4, 4, FollowerLogReadiness.Ready, GroupMemberState.Complete)
        {
            VotingConfiguration = record,
        };
        ReplicaReadinessProbe.MarkLeaderReady(eligibility, 0, in leader, Fingerprint, 1);
        var followers = new ScriptedFollowers();
        var silent = followers.Hang("n2");
        followers.Throw("n3");
        followers.Answer("n4", new FollowerLogAppendResult(true, string.Empty, 2, 4));
        var header = new ReplicaRpcHeader(GroupId, Fingerprint, 1, 2, "n1", "n1");
        var (candidates, budget) = ReplicaReadinessProbe.Plan(eligibility, 0, NeverTimeout, true);

        var round = ReplicaReadinessProbe.ProbeAllAsync(followers.Gateway, (candidates, [.. record.Members]), header, leader, budget, null, token);
        var results = await round.WaitAsync(HangGuard, TimeProvider.System, token);
        _ = await Assert.That(silent.Task.IsCanceled).IsTrue();
        _ = await Assert.That(results[3].Kind).IsEqualTo(ReplicaProbeKind.Accepted);
        ReplicaReadinessProbe.ApplyAll(eligibility, 0, results, in leader, Fingerprint, 1, null);

        var (remaining, full) = ReplicaReadinessProbe.Plan(eligibility, 0, NeverTimeout, true);
        _ = await Assert.That(remaining[1]).IsTrue();
        _ = await Assert.That(remaining[2]).IsFalse();
        _ = await Assert.That(full.IsComplete(0, voting.Voters)).IsFalse();
    }

    /// <summary>A shared vote completes both majorities, while either exclusive voter alone cannot.</summary>
    [Test]
    public async Task JointProbeCountsSharedVoterInBothSets()
    {
        var record = new ReplicaVotingRecord(3, 2, ["n1", "n2", "n3", "n4"], new ReplicaVotingConfiguration(4, 0b0111, 0b1011));
        var eligibility = new ReplicaEligibility(record);
        var ready = new ReplicaProgress(4, 3, 3, 2, Fingerprint, 1);
        _ = await Assert.That(eligibility.TryMarkReady(0, in ready)).IsTrue();
        var budget = ReplicaReadinessProbe.Plan(eligibility, 0, NeverTimeout, true).Budget;

        _ = await Assert.That(budget.IsComplete(1, budget.AlreadyAnswered | 0b0100)).IsFalse();
        _ = await Assert.That(budget.IsComplete(1, budget.AlreadyAnswered | 0b1000)).IsFalse();
        _ = await Assert.That(budget.IsComplete(1, budget.AlreadyAnswered | 0b0010)).IsTrue();
        var full = ReplicaReadinessProbe.Plan(eligibility, 0, NeverTimeout, false).Budget;
        _ = await Assert.That(full.IsComplete(1, 0b0011)).IsFalse();
    }

    /// <summary>A joint readiness probe waits for both voting sets and cancels an unneeded request.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task JointProbeRequiresBothMajorities(CancellationToken cancellationToken)
    {
        var followers = new ScriptedFollowers();
        var silent = followers.Hang("n2");
        followers.Answer("n3", new FollowerLogAppendResult(true, string.Empty, 2, 4));
        var incoming = followers.Hang("n4");
        var voting = new ReplicaVotingConfiguration(4, 0b0111, 0b1110);
        var header = new ReplicaRpcHeader("group", default, 1, 2, "n1", "n1");
        var leader = new FollowerLogStatus("group", default, 1, 2, string.Empty, 4, 2, 3, 3, FollowerLogReadiness.Ready, GroupMemberState.Complete);
        var eligibility = new ReplicaEligibility(new ReplicaVotingRecord(3, 2, ["n1", "n2", "n3", "n4"], in voting));
        ReplicaReadinessProbe.MarkLeaderReady(eligibility, 0, in leader, Fingerprint, 1);
        var (candidates, budget) = ReplicaReadinessProbe.Plan(eligibility, 0, HangGuard, true);

        var round = ReplicaReadinessProbe.ProbeAllAsync(followers.Gateway, (candidates, ["n1", "n2", "n3", "n4"]), header, leader, budget, null, cancellationToken);
        _ = await Assert.That(round.IsCompleted).IsFalse();
        _ = await Assert.That(incoming.Task.IsCanceled).IsFalse();
        incoming.SetResult(new FollowerLogAppendResult(false, RefusalCodes.LogMismatch, 2, 3));
        var results = await round.WaitAsync(TimeSpan.FromSeconds(5), TimeProvider.System, cancellationToken);

        _ = await Assert.That((results[1].Kind, results[2].Kind, results[3].Kind))
                        .IsEqualTo((ReplicaProbeKind.Unreachable, ReplicaProbeKind.Accepted, ReplicaProbeKind.LogMismatch));
        _ = await Assert.That(silent.Task.IsCanceled).IsTrue();
    }

    /// <summary>A newer term in a probe refusal revokes authority while an older-term contact and a pending probe still exist.</summary>
    /// <param name="refusal">The refusal carrying the newer term.</param>
    [Test]
    [Arguments(RefusalCodes.Incomplete)]
    [Arguments(RefusalCodes.StaleTerm)]
    public async Task NewerProbeTermRevokesAuthority(string refusal)
    {
        var time = new FakeTimeProvider();
        var options = new ElectionTimerOptions { ElectionTimeout = TimeSpan.FromMilliseconds(500), JitterSeed = 5UL };
        var state = new ReplicaGroupState(5, options, time);
        state.SetElectionDriven(true);
        _ = state.BecomeLeader(1UL);
        _ = await Assert.That(state.GrantAuthority(1UL)).IsTrue();
        var followers = new ScriptedFollowers();
        followers.Answer("n2", new FollowerLogAppendResult(false, RefusalCodes.LogMismatch, 1, 2));
        followers.Answer("n3", new FollowerLogAppendResult(false, refusal, 2, 0));
        var slow = followers.Hang("n4");

        var pending = ProbeAsync(followers, [false, true, true, true, false], int.MaxValue, CancellationToken.None, state);
        var observedWhileWaiting = (state.HighestObservedTerm, state.HasAuthority, pending.IsCompleted);
        slow.SetResult(new FollowerLogAppendResult(false, RefusalCodes.LogMismatch, 1, 2));
        _ = await pending;

        _ = await Assert.That(observedWhileWaiting).IsEqualTo((2UL, false, false));
        _ = await Assert.That(state.HasAuthority).IsFalse();
    }

    /// <summary>
    /// A follower that answered a start probe from its log counts as in contact with the elected leader; an unreachable or refusing one
    /// does not.
    /// </summary>
    /// <returns>An asynchronous operation.</returns>
    [Test]
    public async Task ProbeAnswersCountAsContact()
    {
        var time = new FakeTimeProvider();
        var options = new ElectionTimerOptions { ElectionTimeout = TimeSpan.FromMilliseconds(500), JitterSeed = 5UL };
        var state = new ReplicaGroupState(5, options, time);
        state.SetElectionDriven(true);
        _ = state.BecomeLeader(2UL);
        time.Advance(options.ElectionTimeout);

        ReplicaReadinessProbe.RecordReply(state, 1, 2UL, new FollowerLogAppendResult(false, RefusalCodes.NotReady, 2, 0));
        var silent = state.HasQuorumContact(0, options.ElectionTimeout);
        ReplicaReadinessProbe.RecordReply(state, 1, 2UL, new FollowerLogAppendResult(true, string.Empty, 2, 3));
        ReplicaReadinessProbe.RecordReply(state, 2, 2UL, new FollowerLogAppendResult(false, RefusalCodes.LogMismatch, 2, 1));

        _ = await Assert.That(silent).IsFalse();
        _ = await Assert.That(state.HasQuorumContact(0, options.ElectionTimeout)).IsTrue();
    }
}
