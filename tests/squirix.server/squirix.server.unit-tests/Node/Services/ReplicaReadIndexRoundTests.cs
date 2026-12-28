using System;
using System.Collections.Concurrent;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Errors;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>
/// The read-index rounds of a leader pipeline in term 2, led from slot 0: a round completes once enough followers to form a
/// majority with the leader answered in the term to a request sent after the round started, and fails for good on a higher term or when the pipeline closes.
/// </summary>
public sealed partial class ReplicaReadIndexRoundTests : ServerUnitTestBase
{
    private const int FiveReplicas = 5;
    private const ulong Term = 2UL;
    private const int ThreeReplicas = 3;

    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);
    private static readonly ReplicaVotingConfiguration Joint = new(5, 0b0_0111, 0b0_1011);

    /// <summary>
    /// Through the observing transport, the reply to a request sent before the round started does not confirm it; the sender, busy when the
    /// round asked for a heartbeat, sends one as soon as its send loop ran out of work, and that reply does.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task BusySenderBeatsOnceIdle(CancellationToken cancellationToken)
    {
        var gateway = new HeldGateway();
        var rounds = new ReplicaReadIndexRound(Term, ThreeReplicas, 0);
        var header = new ReplicaRpcHeader("n1", new byte[] { 9, 8, 7 }, 1, Term, "n1", "n1");
        var sender = new ReplicaFollowerSender(rounds.Observing(gateway, ["n1", "n2", "n3"], in header), "n2", in header, 0, 0, HangGuard) { TimeProvider = TimeProvider.System };
        try
        {
            var idle = sender.TryEnqueueHeartbeat(0UL);
            var inFlight = await gateway.NextAsync(cancellationToken);
            var confirming = rounds.ConfirmAsync(sender, static _ => 1UL, static busy => _ = busy.TryEnqueueHeartbeat(1UL, true), cancellationToken).AsTask();
            _ = inFlight.TrySetResult(Accepted(Term));
            var deferred = await gateway.NextAsync(cancellationToken);
            var heldBack = !confirming.IsCompleted;
            _ = deferred.TrySetResult(Accepted(Term));

            _ = await Assert.That((idle, heldBack, await confirming.WaitAsync(HangGuard, TimeProvider.System, cancellationToken))).IsEqualTo((true, true, 1UL));
        }
        finally
        {
            gateway.ReleaseAll();
            await sender.DisposeAsync();
        }
    }

    /// <summary>A reader that gives up leaves its round in flight: a reader waiting behind it still waits for that round, then gets its own.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task CancelledReaderLeavesRound(CancellationToken cancellationToken)
    {
        var leader = new Leader(8UL);
        using var giveUp = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var cancelled = leader.ConfirmAsync(giveUp.Token);
        var firstTicket = await leader.NextBeatAsync(cancellationToken);
        var waiting = leader.ConfirmAsync(cancellationToken);

        await giveUp.CancelAsync();
        _ = await NodeAsyncAssert.ThrowsAnyAsync<OperationCanceledException>(cancelled, HangGuard, TimeProvider.System, cancellationToken);
        var heldBack = !waiting.IsCompleted;
        leader.Commit = 9UL;
        leader.Rounds.Observe(firstTicket, 1, Accepted(Term));
        var nextTicket = await leader.NextBeatAsync(cancellationToken);
        leader.Rounds.Observe(nextTicket, 1, Accepted(Term));

        _ = await Assert.That((heldBack, await waiting.WaitAsync(HangGuard, TimeProvider.System, cancellationToken))).IsEqualTo((true, 9UL));
    }

    /// <summary>Closing the pipeline fails the round in flight as an unconfirmed read quorum, and every later round as well.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task CloseFaultsOpenRounds(CancellationToken cancellationToken)
    {
        var leader = new Leader(2UL);

        var confirming = leader.ConfirmAsync(cancellationToken);
        _ = await leader.NextBeatAsync(cancellationToken);
        leader.Rounds.Close();
        var refused = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(confirming, HangGuard, TimeProvider.System, cancellationToken);
        var later = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(
            leader.ConfirmAsync(cancellationToken),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);

        _ = await Assert.That((refused.StatusCode, refused.Message)).IsEqualTo((FrameStatus.Unavailable, ServerOpContract.ReadQuorumUnconfirmedDetail));
        _ = await Assert.That(later.Message).IsEqualTo(ServerOpContract.ReadQuorumUnconfirmedDetail);
        _ = await Assert.That(later).IsNotSameReferenceAs(refused);
    }

    /// <summary>A reply in a higher term fails the round in flight and every later one as stale-term.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task HigherTermFaultsRound(CancellationToken cancellationToken)
    {
        var leader = new Leader(3UL);

        var confirming = leader.ConfirmAsync(cancellationToken);
        var ticket = await leader.NextBeatAsync(cancellationToken);
        leader.Rounds.Observe(ticket, 1, Accepted(Term + 1));
        leader.Rounds.Close();
        var refused = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(confirming, HangGuard, TimeProvider.System, cancellationToken);
        var later = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(
            leader.ConfirmAsync(cancellationToken),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);

        _ = await Assert.That((refused.StatusCode, refused.Message)).IsEqualTo((FrameStatus.FailedPrecondition, "stale-term"));
        _ = await Assert.That((later.StatusCode, later.Message)).IsEqualTo((FrameStatus.FailedPrecondition, "stale-term"));
    }

    /// <summary>An incomplete reply is no contact and does not confirm the round; the reply of another follower does.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task IncompleteReplyDoesNotConfirm(CancellationToken cancellationToken)
    {
        var leader = new Leader(5UL);

        var confirming = leader.ConfirmAsync(cancellationToken);
        var ticket = await leader.NextBeatAsync(cancellationToken);
        leader.Rounds.Observe(ticket, 1, Rejected(FollowerLogRefusal.Incomplete));
        var held = !confirming.IsCompleted;
        leader.Rounds.Observe(ticket, 2, Accepted(Term));

        _ = await Assert.That((held, await confirming.WaitAsync(HangGuard, TimeProvider.System, cancellationToken))).IsEqualTo((true, 5UL));
    }

    /// <summary>A reader that arrives while a round is in flight does not share it: it starts the next round, at the commit index of its arrival.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task LateReaderJoinsNextRound(CancellationToken cancellationToken)
    {
        var leader = new Leader(5UL);
        var first = leader.ConfirmAsync(cancellationToken);
        var firstTicket = await leader.NextBeatAsync(cancellationToken);
        leader.Commit = 6UL;

        var late = leader.ConfirmAsync(cancellationToken);
        leader.Rounds.Observe(firstTicket, 1, Accepted(Term));
        var firstIndex = await first.WaitAsync(HangGuard, TimeProvider.System, cancellationToken);
        var lateTicket = await leader.NextBeatAsync(cancellationToken);
        var lateWaited = !late.IsCompleted;
        leader.Rounds.Observe(lateTicket, 2, Accepted(Term));

        _ = await Assert.That((firstIndex, lateWaited, await late.WaitAsync(HangGuard, TimeProvider.System, cancellationToken))).IsEqualTo((5UL, true, 6UL));
        _ = await Assert.That(lateTicket).IsGreaterThan(firstTicket);
    }

    /// <summary>A log mismatch from a follower in the term is an answer from its log: it counts as contact and confirms the round.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task LogMismatchReplyConfirms(CancellationToken cancellationToken)
    {
        var leader = new Leader(4UL);

        var confirming = leader.ConfirmAsync(cancellationToken);
        var ticket = await leader.NextBeatAsync(cancellationToken);
        leader.Rounds.Observe(ticket, 1, Rejected(FollowerLogRefusal.LogMismatch));
        leader.Rounds.Close();

        _ = await Assert.That(await confirming.WaitAsync(HangGuard, TimeProvider.System, cancellationToken)).IsEqualTo(4UL);
    }

    /// <summary>The round takes the commit index, sends one heartbeat, and completes with that index once a follower answers in the term.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task MajorityCompletesRound(CancellationToken cancellationToken)
    {
        var leader = new Leader(7UL);

        var confirming = leader.ConfirmAsync(cancellationToken);
        var ticket = await leader.NextBeatAsync(cancellationToken);
        var waited = !confirming.IsCompleted;
        leader.Rounds.Observe(ticket, 1, Accepted(Term));

        _ = await Assert.That((waited, await confirming.WaitAsync(HangGuard, TimeProvider.System, cancellationToken))).IsEqualTo((true, 7UL));
    }

    /// <summary>In a group of five, the leader and two followers that answered in the term are a majority: the round confirms.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task MajorityOfFiveConfirms(CancellationToken cancellationToken)
    {
        var leader = new Leader(6UL, FiveReplicas);

        var confirming = leader.ConfirmAsync(cancellationToken);
        var ticket = await leader.NextBeatAsync(cancellationToken);
        leader.Rounds.Observe(ticket, 1, Accepted(Term));
        leader.Rounds.Observe(ticket, 2, Accepted(Term));
        leader.Rounds.Close();

        _ = await Assert.That(await confirming.WaitAsync(HangGuard, TimeProvider.System, cancellationToken)).IsEqualTo(6UL);
    }

    /// <summary>In a group of five, the leader and one follower are no majority: the round stays unconfirmed.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task MinorityReplyDoesNotConfirm(CancellationToken cancellationToken)
    {
        var leader = new Leader(6UL, FiveReplicas);

        var confirming = leader.ConfirmAsync(cancellationToken);
        var ticket = await leader.NextBeatAsync(cancellationToken);
        leader.Rounds.Observe(ticket, 1, Accepted(Term));
        leader.Rounds.Close();
        var refused = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(confirming, HangGuard, TimeProvider.System, cancellationToken);

        _ = await Assert.That((refused.StatusCode, refused.Message)).IsEqualTo((FrameStatus.Unavailable, ServerOpContract.ReadQuorumUnconfirmedDetail));
    }

    /// <summary>The common majority confirms, and delayed contacts cannot confirm a later read.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task OnlyFreshJointMajorityConfirms(CancellationToken cancellationToken)
    {
        var leader = new Leader(11, in Joint);
        var accepted = Accepted(Term);
        var first = leader.ConfirmAsync(cancellationToken);
        var ticket = await leader.NextBeatAsync(cancellationToken);
        leader.Rounds.Observe(ticket, 1, in accepted);
        _ = await Assert.That(await first.WaitAsync(HangGuard, TimeProvider.System, cancellationToken)).IsEqualTo(11UL);

        leader.Commit = 12;
        var second = leader.ConfirmAsync(cancellationToken);
        var nextTicket = await leader.NextBeatAsync(cancellationToken);
        leader.Rounds.Observe(ticket, 1, in accepted);
        leader.Rounds.Observe(nextTicket, 2, in accepted);
        leader.Rounds.Close();

        var failure = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(second, HangGuard, TimeProvider.System, cancellationToken);
        _ = await Assert.That(failure.Message).IsEqualTo(ServerOpContract.ReadQuorumUnconfirmedDetail);
    }

    /// <summary>A delayed majority confirms only the old index, even if delivered twice after a newer write.</summary>
    /// <param name="replicas">Data group size.</param>
    /// <param name="token">Test cancellation token.</param>
    [Test]
    [Arguments(ThreeReplicas)]
    [Arguments(FiveReplicas)]
    public async Task PostAckReadersRequireFreshMajority(int replicas, CancellationToken token)
    {
        var leader = new Leader(7, replicas);
        var old = leader.ConfirmAsync(token);
        var held = await leader.NextBeatAsync(token);
        var majority = replicas / 2;
        for (var slot = 1; slot < majority; slot++)
            leader.Rounds.Observe(held, slot, Accepted(Term));

        leader.Commit = 8;
        var fresh = leader.ConfirmAsync(token);
        _ = await Assert.That(old.IsCompleted || fresh.IsCompleted).IsFalse();
        leader.Rounds.Observe(held, majority, Accepted(Term));
        _ = await Assert.That(await old.WaitAsync(HangGuard, TimeProvider.System, token)).IsEqualTo(7UL);
        var current = await leader.NextBeatAsync(token);
        _ = await Assert.That(current).IsGreaterThan(held);
        for (var slot = 1; slot < replicas; slot++)
            leader.Rounds.Observe(held, slot, Accepted(Term));

        for (var slot = 1; slot < majority; slot++)
            leader.Rounds.Observe(current, slot, Accepted(Term));

        _ = await Assert.That(fresh.IsCompleted).IsFalse();
        leader.Rounds.Observe(current, majority, Accepted(Term));
        _ = await Assert.That(await fresh.WaitAsync(HangGuard, TimeProvider.System, token)).IsEqualTo(8UL);
    }

    /// <summary>
    /// A reply to a request sent before the round started does not confirm it, even when it arrives later: the round, closed right after those
    /// replies, is still unconfirmed.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task PreRoundReplyDoesNotCount(CancellationToken cancellationToken)
    {
        var leader = new Leader(4UL);
        var before = leader.Rounds.Ticket();

        var confirming = leader.ConfirmAsync(cancellationToken);
        _ = await leader.NextBeatAsync(cancellationToken);
        leader.Rounds.Observe(before, 1, Accepted(Term));
        leader.Rounds.Observe(before, 2, Accepted(Term));
        leader.Rounds.Close();
        var refused = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(confirming, HangGuard, TimeProvider.System, cancellationToken);

        _ = await Assert.That((refused.StatusCode, refused.Message)).IsEqualTo((FrameStatus.Unavailable, ServerOpContract.ReadQuorumUnconfirmedDetail));
    }

    /// <summary>Two groups in the same term and read round cannot pool votes from a shared follower.</summary>
    /// <param name="cancellationToken">Test cancellation.</param>
    [Test]
    public async Task SharedVoterConfirmsOnlyItsOwnGroup(CancellationToken cancellationToken)
    {
        var left = new Leader(7UL, FiveReplicas);
        var right = new Leader(9UL, FiveReplicas);
        var first = left.ConfirmAsync(cancellationToken);
        var second = right.ConfirmAsync(cancellationToken);
        var a = await left.NextBeatAsync(cancellationToken);
        var b = await right.NextBeatAsync(cancellationToken);
        _ = await Assert.That(a).IsEqualTo(b);
        left.Rounds.Observe(a, 1, Accepted(Term));
        right.Rounds.Observe(b, 2, Accepted(Term));
        _ = await Assert.That(first.IsCompleted || second.IsCompleted).IsFalse();

        left.Rounds.Observe(a, 2, Accepted(Term));
        _ = await Assert.That(await first.WaitAsync(HangGuard, TimeProvider.System, cancellationToken)).IsEqualTo(7UL);
        right.Rounds.Observe(b, 1, Accepted(Term - 1));
        _ = await Assert.That(second.IsCompleted).IsFalse();
        right.Rounds.Observe(b, 1, Accepted(Term));
        _ = await Assert.That(await second.WaitAsync(HangGuard, TimeProvider.System, cancellationToken)).IsEqualTo(9UL);
    }

    /// <summary>A read round refuses old-only, new-only and learner contacts.</summary>
    /// <param name="other">The old-only, new-only or learner slot.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments(2)]
    [Arguments(3)]
    [Arguments(4)]
    public async Task SingleMajorityCannotRead(int other, CancellationToken cancellationToken)
    {
        var leader = new Leader(11, in Joint);
        var confirming = leader.ConfirmAsync(cancellationToken);
        var ticket = await leader.NextBeatAsync(cancellationToken);
        leader.Rounds.Observe(ticket, other, Accepted(Term));
        leader.Rounds.Close();

        var failure = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(confirming, HangGuard, TimeProvider.System, cancellationToken);
        _ = await Assert.That(failure.Message).IsEqualTo(ServerOpContract.ReadQuorumUnconfirmedDetail);
    }

    private static FollowerLogAppendResult Accepted(ulong term) => new(true, string.Empty, term, 0UL);

    private static FollowerLogAppendResult Rejected(string refusal) => new(false, refusal, Term, 0UL);

    /// <summary>Follower transport that holds every request until the test answers it, handing the requests out in arrival order.</summary>
    private sealed class HeldGateway : IReplicaRpcGateway
    {
        private readonly Channel<TaskCompletionSource<FollowerLogAppendResult>> _arrivals = Channel.CreateUnbounded<TaskCompletionSource<FollowerLogAppendResult>>();
        private readonly ConcurrentQueue<TaskCompletionSource<FollowerLogAppendResult>> _held = new();

        public Task<FollowerLogAppendResult> AppendEntriesAsync(string nodeId, ReplicaRpcHeader header, FollowerBatch batch, CancellationToken cancellationToken)
        {
            var answer = new TaskCompletionSource<FollowerLogAppendResult>(TaskCreationOptions.RunContinuationsAsynchronously);
            _held.Enqueue(answer);
            _ = _arrivals.Writer.TryWrite(answer);
            return answer.Task;
        }

        /// <summary>Waits for the next request.</summary>
        /// <param name="cancellationToken">The test cancellation token.</param>
        /// <returns>The answer of the request.</returns>
        internal Task<TaskCompletionSource<FollowerLogAppendResult>> NextAsync(CancellationToken cancellationToken) =>
            _arrivals.Reader.ReadAsync(cancellationToken).AsTask().WaitAsync(HangGuard, TimeProvider.System, cancellationToken);

        /// <summary>Answers every held request, so no send loop outlives the test.</summary>
        internal void ReleaseAll()
        {
            foreach (var answer in _held)
                _ = answer.TrySetResult(Accepted(Term));
        }
    }

    /// <summary>The leader side of the rounds: a commit index the test moves, and a heartbeat that reports the ticket of the requests it sends.</summary>
    private sealed class Leader
    {
        private readonly Channel<long> _beats = Channel.CreateUnbounded<long>();

        internal Leader(ulong commit, int replicaCount = ThreeReplicas)
        {
            Commit = commit;
            Rounds = new ReplicaReadIndexRound(Term, replicaCount, 0);
        }

        internal Leader(ulong commit, in ReplicaVotingConfiguration voting)
        {
            Commit = commit;
            Rounds = new ReplicaReadIndexRound(Term, in voting, 0);
        }

        internal ulong Commit { get; set; }

        internal ReplicaReadIndexRound Rounds { get; }

        internal Task<ulong> ConfirmAsync(CancellationToken cancellationToken) => Rounds.ConfirmAsync(
            this,
            static leader => leader.Commit,
            static leader => _ = leader._beats.Writer.TryWrite(leader.Rounds.Ticket()),
            cancellationToken).AsTask();

        /// <summary>Waits for the next heartbeat a round sent and returns the ticket of its requests.</summary>
        /// <param name="cancellationToken">The test cancellation token.</param>
        /// <returns>The ticket.</returns>
        internal Task<long> NextBeatAsync(CancellationToken cancellationToken) =>
            _beats.Reader.ReadAsync(cancellationToken).AsTask().WaitAsync(HangGuard, TimeProvider.System, cancellationToken);
    }
}
