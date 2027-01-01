using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Storage.Replication;
using Squirix.Server.Threading;
using Squirix.Server.UnitTests.Support;
using Squirix.Testing;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using TUnit.Mocks;
using TUnit.Mocks.Arguments;
using TUnit.Mocks.Generated;
using static Squirix.Server.UnitTests.Support.ElectionTestDoubles;

namespace Squirix.Server.UnitTests.Cluster.Replication;

/// <summary>The election driver under failing logs, racing terms, and voters that never answer.</summary>
[Immutable]
public sealed class ReplicaGroupElectionEdgeTests : ServerUnitTestBase
{
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);
    private static readonly string[] Three = ["n2", "n1", "n3"];

    /// <summary>A copy marked incomplete between the check that opens the vote round and the own vote gives the round up: no vote is asked and nothing is led.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task CopyMarkedDuringSelfVoteLosesRound(CancellationToken cancellationToken)
    {
        var marked = 0;
        var log = IFollowerLog.Mock(MockBehavior.Strict);
        _ = log.GetStatusAsync(Arg.Any<CancellationToken>()).ReturnsAsync(_ =>
            new ValueTask<FollowerLogStatus>(Status("n2", FollowerLogReadiness.Ready, Volatile.Read(ref marked) == 0 ? GroupMemberState.Complete : GroupMemberState.Incomplete)));
        _ = log.RequestVoteAsync(Arg.Any<ElectionVoteRequest>(), Arg.Any<CancellationToken>()).ReturnsAsync((_, _) =>
        {
            Volatile.Write(ref marked, 1);
            return Task.FromResult(new FollowerLogVoteResult(true, string.Empty, 2UL));
        });
        var time = new FakeTimeProvider();
        var state = new ReplicaGroupState(3, Options, time);
        state.ApplyBlock.Assess();
        var votes = new ScriptedVotes(Grant);
        var leadership = new RecordingLeadership(state);
        var election = new ReplicaGroupElection(state, log.Object, votes, leadership, Three, Header("n2"));
        _ = await election.StepAsync(cancellationToken);
        time.Advance(Options.ElectionTimeout);

        var outcome = await election.StepAsync(cancellationToken);

        _ = await Assert.That(outcome).IsEqualTo(new ElectionOutcome(ElectionEvent.VoteLost, 2UL));
        _ = await Assert.That((state.Role, leadership.Calls)).IsEqualTo((ReplicaGroupRole.Follower, string.Empty));
        var requestedVote = false;
        foreach (var call in votes.GetCalls())
        {
            if (!call.PreVote)
            {
                requestedVote = true;
                break;
            }
        }

        _ = await Assert.That(requestedVote).IsFalse().Because("No vote is asked for a round the copy gave up.");
    }

    /// <summary>A higher term the log cannot make durable is retried after a full election timeout, never in a busy loop.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task FailedTermPersistRearms(CancellationToken cancellationToken)
    {
        var log = IFollowerLog.Mock(MockBehavior.Strict);
        _ = log.GetStatusAsync(Arg.Any<CancellationToken>()).ReturnsAsync(new ValueTask<FollowerLogStatus>(Status("n2", FollowerLogReadiness.Ready)));
        _ = log.ObserveTermAsync(Arg.Any<ulong>(), Arg.Any<CancellationToken>()).ReturnsAsync(Task.FromResult(0UL));
        var state = new ReplicaGroupState(3, Options, new FakeTimeProvider());
        var election = Create(state, log.Object, "n2", Three);
        _ = await election.StepAsync(cancellationToken);
        state.ObserveHigherTerm(5UL);

        var outcome = await election.StepAsync(cancellationToken);

        _ = await Assert.That(outcome).IsEqualTo(new ElectionOutcome(ElectionEvent.TermNotDurable, 5UL));
        _ = await Assert.That(election.NextDelay()).IsEqualTo(Options.ElectionTimeout);
    }

    /// <summary>A higher term posted while the vote round ran beats the grants: the candidate follows it and promotes nothing.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task HigherTermDuringRoundWins(CancellationToken cancellationToken)
    {
        ReplicaGroupState? state = null;
        var votes = new ScriptedVotes(call =>
        {
            if (!call.PreVote)
                state?.ObserveHigherTerm(5UL);

            return Grant(call);
        });
        await using var scope = await OpenAsync("n2", 3, votes);
        state = scope.State;
        var election = CreateElection(scope, Three);
        _ = await election.StepAsync(cancellationToken);
        scope.Time.Advance(Options.ElectionTimeout);

        var outcome = await election.StepAsync(cancellationToken);

        _ = await Assert.That(outcome).IsEqualTo(new ElectionOutcome(ElectionEvent.TermObserved, 5UL));
        _ = await Assert.That((scope.State.Role, scope.Leadership.Calls)).IsEqualTo((ReplicaGroupRole.Follower, string.Empty));
    }

    /// <summary>Lost vote replies allow one fresh tally in the same term. A late refusal cannot elect the candidate.</summary>
    /// <param name="grant">Whether the voters confirm the durable ballot on the second request.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task LostRepliesRepeatOnlyTheSameBallot(bool grant, CancellationToken cancellationToken)
    {
        var votes = new DelayedVotes(grant);
        await using var scope = await OpenAsync("n2", 3, votes);
        var election = CreateElection(scope, Three);
        _ = await election.StepAsync(cancellationToken);
        scope.Time.Advance(Options.ElectionTimeout);
        var campaign = election.StepAsync(cancellationToken);
        await votes.Started.Task.WaitAsync(HangGuard, TimeProvider.System, cancellationToken);
        _ = await Assert.That(campaign.IsCompleted).IsFalse();
        scope.Time.Advance(Options.VoteRpcTimeout);
        var outcome = await campaign.WaitAsync(HangGuard, TimeProvider.System, cancellationToken);

        _ = await Assert.That(votes.Requests).IsEqualTo(4);
        _ = await Assert.That(outcome).IsEqualTo(new ElectionOutcome(grant ? ElectionEvent.Authorized : ElectionEvent.VoteLost, 2UL));
        _ = await Assert.That(scope.Leadership.Calls.Length == 0).IsEqualTo(!grant);
    }

    /// <summary>A silent voter the outcome depends on is given up on at the vote timeout.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task NeededSilentVoterTimesOut(CancellationToken cancellationToken)
    {
        var votes = new SilentVoter("n3", true);
        await using var scope = await OpenAsync("n2", 3, votes);
        var election = CreateElection(scope, Three);
        _ = await election.StepAsync(cancellationToken);
        scope.Time.Advance(Options.ElectionTimeout);

        var step = election.StepAsync(cancellationToken);
        var arrived = await votes.Arrivals.WaitAsync(HangGuard, cancellationToken);
        var pending = !step.IsCompleted;
        scope.Time.Advance(Options.VoteRpcTimeout);
        var outcome = await step.WaitAsync(HangGuard, TimeProvider.System, cancellationToken);

        _ = await Assert.That((arrived, pending)).IsEqualTo((true, true));
        _ = await Assert.That(outcome).IsEqualTo(new ElectionOutcome(ElectionEvent.PreVoteLost, 0UL));
    }

    /// <summary>
    /// A term the log adopted from a new leader is followed at the start of the next step, so a later contact in that term no longer wakes
    /// the driver.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task NewerDurableTermIsFollowed(CancellationToken cancellationToken)
    {
        await using var scope = await OpenAsync("n2", 3, new ScriptedVotes(Grant));
        var election = CreateElection(scope, Three);
        _ = await election.StepAsync(cancellationToken);
        _ = await scope.Log.AppendAsync(new FollowerLogAppendRequest("n2", 3UL, 0UL, 0UL, 0UL, ReadOnlyMemory<FollowerLogEntry>.Empty), cancellationToken);
        scope.State.ObserveLeaderContact("n2", 3UL);
        _ = await scope.State.WaitAsync(TimeSpan.Zero, cancellationToken);

        var outcome = await election.StepAsync(cancellationToken);
        scope.State.ObserveLeaderContact("n2", 3UL);

        _ = await Assert.That(outcome).IsEqualTo(new ElectionOutcome(ElectionEvent.None, 3UL));
        _ = await Assert.That((scope.State.Term, scope.State.Role)).IsEqualTo((3UL, ReplicaGroupRole.Follower));
        _ = await Assert.That(await scope.State.WaitAsync(TimeSpan.Zero, cancellationToken)).IsEqualTo(TimedWaitResult.TimedOut);
    }

    /// <summary>
    /// The own group waits for a ready log before it decides its provisional term, and a log that moved past term one meanwhile is
    /// followed instead of led.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task OwnGroupStartWaitsForReadyLog(CancellationToken cancellationToken)
    {
        var reads = 0;
        var log = IFollowerLog.Mock(MockBehavior.Strict);
        _ = log.GetStatusAsync(Arg.Any<CancellationToken>()).ReturnsAsync(_ =>
            new ValueTask<FollowerLogStatus>(Status("n1", Interlocked.Increment(ref reads) == 1 ? FollowerLogReadiness.Failed : FollowerLogReadiness.Ready)));
        _ = log.ObserveTermAsync(Arg.Any<ulong>(), Arg.Any<CancellationToken>()).ReturnsAsync(Task.FromResult(2UL));
        var state = new ReplicaGroupState(3, Options, new FakeTimeProvider());
        state.ApplyBlock.Assess();
        var leadership = new RecordingLeadership(state);
        var election = new ReplicaGroupElection(state, log.Object, new ScriptedVotes(Grant), leadership, ["n1", "n2", "n3"], Header("n1"));

        var waiting = await election.StepAsync(cancellationToken);
        var waitingDelay = election.NextDelay();
        var started = await election.StepAsync(cancellationToken);

        _ = await Assert.That((waiting.Event, waitingDelay)).IsEqualTo((ElectionEvent.None, Options.HeartbeatInterval));
        _ = await Assert.That(started).IsEqualTo(new ElectionOutcome(ElectionEvent.TermObserved, 2UL));
        _ = await Assert.That((state.Role, leadership.Calls)).IsEqualTo((ReplicaGroupRole.Follower, string.Empty));
    }

    /// <summary>A voter that never answers does not delay an election the others decide, in either round.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task SilentVoterDoesNotDelayElection(CancellationToken cancellationToken)
    {
        var votes = new SilentVoter("n3", false);
        await using var scope = await OpenAsync("n2", 3, votes);
        var election = CreateElection(scope, Three);
        _ = await election.StepAsync(cancellationToken);
        scope.Time.Advance(Options.ElectionTimeout);

        var outcome = await election.StepAsync(cancellationToken).WaitAsync(HangGuard, TimeProvider.System, cancellationToken);

        _ = await Assert.That(outcome).IsEqualTo(new ElectionOutcome(ElectionEvent.Authorized, 2UL));
        _ = await Assert.That(votes.Canceled).IsEqualTo(2);
    }

    /// <summary>A copy whose log is not ready does not campaign: the election is denied as not caught up and no vote is asked.</summary>
    /// <param name="failed">Whether the log reports a failed startup validation; otherwise it reports none yet.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task UnreadyLogIsDeniedAsNotCaughtUp(bool failed, CancellationToken cancellationToken)
    {
        var log = IFollowerLog.Mock(MockBehavior.Strict);
        _ = log.GetStatusAsync(Arg.Any<CancellationToken>())
               .ReturnsAsync(new ValueTask<FollowerLogStatus>(Status("n2", failed ? FollowerLogReadiness.Failed : FollowerLogReadiness.Unknown)));
        var time = new FakeTimeProvider();
        var votes = new ScriptedVotes(Grant);
        var state = new ReplicaGroupState(3, Options, time);
        var election = new ReplicaGroupElection(state, log.Object, votes, new RecordingLeadership(state), Three, Header("n2"));
        _ = await election.StepAsync(cancellationToken);
        time.Advance(Options.ElectionTimeout + Options.MaxJitter);

        var outcome = await election.StepAsync(cancellationToken);

        _ = await Assert.That(outcome).IsEqualTo(new ElectionOutcome(ElectionEvent.Denied, 0UL, FailoverDenial.LogNotCaughtUp));
        _ = await Assert.That(votes.GetCalls().Length).IsEqualTo(0);
    }

    /// <summary>A vote for another candidate in the proposed term, cast while the pre-vote ran, ends the round without leading.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task VoteForOtherCandidateEndsRound(CancellationToken cancellationToken)
    {
        var votes = new RacingVotes();
        await using var scope = await OpenAsync("n2", 3, votes);
        votes.Log = scope.Log;
        var election = CreateElection(scope, Three);
        _ = await election.StepAsync(cancellationToken);
        scope.Time.Advance(Options.ElectionTimeout);

        var outcome = await election.StepAsync(cancellationToken);

        _ = await Assert.That(outcome).IsEqualTo(new ElectionOutcome(ElectionEvent.VoteLost, 2UL));
        var status = await scope.Log.GetStatusAsync(cancellationToken);
        _ = await Assert.That((status.CurrentTerm, status.VotedFor, scope.Leadership.Calls)).IsEqualTo((2UL, "n3", string.Empty));
    }

    private static ReplicaGroupElection Create(ReplicaGroupState state, IFollowerLog log, string groupId, string[] members) => new(
        state,
        log,
        new ScriptedVotes(Grant),
        new RecordingLeadership(state),
        members,
        Header(groupId));

    private static FollowerLogVoteResult? Grant(VoteCall call) => new(true, string.Empty, call.PreVote ? 0UL : call.Term);

    private static ReplicaRpcHeader Header(string groupId) => new(groupId, ReadOnlyMemory<byte>.Empty, 1UL, 0UL, string.Empty, "n1");

    private static FollowerLogStatus Status(string groupId, FollowerLogReadiness readiness, GroupMemberState memberState = GroupMemberState.Complete) => new(
        groupId,
        ReadOnlyMemory<byte>.Empty,
        1UL,
        0UL,
        string.Empty,
        0UL,
        0UL,
        0UL,
        0UL,
        readiness,
        memberState);

    /// <summary>Voters whose first pre-vote makes the candidate log vote for another candidate in the proposed term, then grant.</summary>
    [ThreadSafe]
    private sealed class RacingVotes : IReplicaVoteGateway
    {
        private int _raced;

        internal FollowerLog? Log { get; set; }

        public async Task<FollowerLogVoteResult> PreVoteAsync(string nodeId, ReplicaRpcHeader header, ulong lastLogIndex, ulong lastLogTerm, CancellationToken cancellationToken)
        {
            if (Interlocked.Exchange(ref _raced, 1) == 0 && Log is { } log)
                _ = await log.RequestVoteAsync(new ElectionVoteRequest("n3", header.Term, 0UL, 0UL), CancellationToken.None);

            return new FollowerLogVoteResult(true, string.Empty, 0UL);
        }

        public Task<FollowerLogVoteResult> RequestVoteAsync(string nodeId, ReplicaRpcHeader header, ulong lastLogIndex, ulong lastLogTerm, CancellationToken cancellationToken) =>
            Task.FromResult(new FollowerLogVoteResult(true, string.Empty, header.Term));
    }

    [ThreadSafe]
    private sealed class DelayedVotes : IReplicaVoteGateway
    {
        private readonly bool _grant;
        private int _requests;

        internal DelayedVotes(bool grant)
        {
            _grant = grant;
        }

        internal int Requests => Volatile.Read(ref _requests);

        internal TaskCompletionSource Started { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task<FollowerLogVoteResult> PreVoteAsync(string nodeId, ReplicaRpcHeader header, ulong lastLogIndex, ulong lastLogTerm, CancellationToken cancellationToken) =>
            Task.FromResult(new FollowerLogVoteResult(true, string.Empty, 1UL));

        public async Task<FollowerLogVoteResult> RequestVoteAsync(string nodeId, ReplicaRpcHeader header, ulong lastLogIndex, ulong lastLogTerm, CancellationToken cancellationToken)
        {
            var request = Interlocked.Increment(ref _requests);
            if (request == 2)
                Started.SetResult();

            if (request <= 2)
                await Task.Delay(Timeout.InfiniteTimeSpan, TimeProvider.System, cancellationToken);

            var granted = _grant && header.Term == 2 && string.Equals(header.SenderNodeId, "n1", StringComparison.Ordinal);
            return new FollowerLogVoteResult(granted, granted ? string.Empty : "refused", header.Term);
        }
    }

    /// <summary>Voters of which one never answers until its call is canceled; every call to it is signaled and canceled calls are counted.</summary>
    [ThreadSafe]
    private sealed class SilentVoter : IReplicaVoteGateway
    {
        private readonly bool _refuseOthers;
        private readonly string _silent;
        private int _canceled;

        internal SilentVoter(string silent, bool refuseOthers)
        {
            _silent = silent;
            _refuseOthers = refuseOthers;
        }

        internal SemaphoreSlim Arrivals { get; } = new(0);

        internal int Canceled => Volatile.Read(ref _canceled);

        public Task<FollowerLogVoteResult> PreVoteAsync(string nodeId, ReplicaRpcHeader header, ulong lastLogIndex, ulong lastLogTerm, CancellationToken cancellationToken) =>
            AnswerAsync(nodeId, 0UL, cancellationToken);

        public Task<FollowerLogVoteResult> RequestVoteAsync(string nodeId, ReplicaRpcHeader header, ulong lastLogIndex, ulong lastLogTerm, CancellationToken cancellationToken) =>
            AnswerAsync(nodeId, header.Term, cancellationToken);

        private async Task<FollowerLogVoteResult> AnswerAsync(string nodeId, ulong term, CancellationToken cancellationToken)
        {
            if (!string.Equals(nodeId, _silent, StringComparison.Ordinal))
                return new FollowerLogVoteResult(!_refuseOthers, _refuseOthers ? "refused" : string.Empty, term);

            _ = Arrivals.Release();
            try
            {
                await Task.Delay(Timeout.InfiniteTimeSpan, TimeProvider.System, cancellationToken);
            }
            catch (OperationCanceledException)
            {
                _ = Interlocked.Increment(ref _canceled);
                throw;
            }

            throw new InvalidOperationException("A silent voter never answers.");
        }
    }
}
