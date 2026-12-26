using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.UnitTests.Support.ElectionTestDoubles;
using static Squirix.Server.UnitTests.Support.ReplicaSenderTestKit;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Checks replica follower sender isolation.</summary>
[Immutable]
public sealed class ReplicaFollowerSenderIsolationTests : ServerUnitTestBase
{
    /// <summary>Checks that shared voter can answer second group first.</summary>
    /// <param name="size">Size of the test input.</param>
    /// <param name="token">Cancels the scenario.</param>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    [Arguments(1)]
    [Arguments(2)]
    public async Task SharedVoterCanAnswerSecondGroupFirst(int size, CancellationToken token)
    {
        var wire = new ParkingFollowerGateway { ObservesCancellation = true };
        var firstRound = new ReplicaReadIndexRound(2, 3, 0);
        var secondRound = new ReplicaReadIndexRound(2, 3, 0);
        await using var first = Sender("a", firstRound);
        await using var second = Sender("b", secondRound);
        var a = new ReplicaCommitQuorum(3);
        var b = new ReplicaCommitQuorum(3);
        var last = ulong.CreateChecked(size);
        a.Admit(0, last);
        b.Admit(0, last);
        var held = Queue(first, "a", size);
        var slow = await BoundedAsync(wire.CallAsync(0), token);
        var readA = ReadAsync(firstRound, first);
        var readB = ReadAsync(secondRound, second);
        var beat = await BoundedAsync(wire.CallAsync(1), token);
        var ready = Queue(second, "b", size);
        _ = await Assert.That((slow.Count, beat.Count)).IsEqualTo((size, 0));
        beat.Accept();
        _ = await Assert.That(await BoundedAsync(readB, token)).IsEqualTo(0UL);
        var fast = await BoundedAsync(wire.CallAsync(2), token);
        _ = await Assert.That(fast.Count).IsEqualTo(size);
        fast.Accept();
        var replies = await BoundedAsync(Task.WhenAll(ready), token);
        await VerifyReorderedRepliesAsync(a, b, replies, size, last);

        _ = await Assert.That(a.FindCommitIndex(0, last)).IsEqualTo(0UL);
        _ = await Assert.That((readA.IsCompleted, held[0].IsCompleted)).IsEqualTo((false, false));
        slow.Accept();
        var fresh = await BoundedAsync(wire.CallAsync(3), token);
        _ = await Assert.That((fresh.Count, fresh.PrevLogIndex, readA.IsCompleted)).IsEqualTo((0, last, false));
        foreach (var reply in await BoundedAsync(Task.WhenAll(held), token))
            _ = await Assert.That(a.TryRecord(1, in reply, Mutation("a", reply.LogIndex))).IsTrue();

        _ = await Assert.That(a.FindCommitIndex(0, last)).IsEqualTo(last);
        fresh.Accept();
        _ = await Assert.That(await BoundedAsync(readA, token)).IsEqualTo(0UL);
        return;

        ReplicaFollowerSender Sender(string group, ReplicaReadIndexRound rounds)
        {
            var header = Header with { GroupId = group, Term = 2 };
            return new ReplicaFollowerSender(rounds.Observing(wire, ["n1", "n2", "n3"], in header), "n2", in header, 0, 0, HangGuard)
            { TimeProvider = TimeProvider.System };
        }

        Task<ulong> ReadAsync(ReplicaReadIndexRound rounds, ReplicaFollowerSender sender)
        {
            return rounds.ConfirmAsync(sender, static _ => 0UL, static target => target.TryEnqueueHeartbeat(0, true), token).AsTask();
        }
    }

    /// <summary>Checks that another term cannot renew tenure or acknowledge reused index.</summary>
    /// <param name="size">Size of the test input.</param>
    /// <param name="replyTerm">Term reported by the responding peer.</param>
    /// <param name="token">Cancels the scenario.</param>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    [Arguments(0, 1)]
    [Arguments(1, 1)]
    [Arguments(2, 1)]
    [Arguments(0, 3)]
    [Arguments(1, 3)]
    [Arguments(2, 3)]
    public async Task NewTermCannotConfirmReusedIndex(int size, int replyTerm, CancellationToken token)
    {
        var votes = new ScriptedVotes(static call => new FollowerLogVoteResult(true, string.Empty, call.PreVote ? 0UL : call.Term));
        await using var group = await OpenAsync("a", 3, votes);
        var election = CreateElection(group, ["n1", "n2", "n3"]);
        _ = await election.StepAsync(token);
        group.Time.Advance(Options.ElectionTimeout);
        _ = await Assert.That(await election.StepAsync(token)).IsEqualTo(new ElectionOutcome(ElectionEvent.Authorized, 2));
        var observed = new TaskCompletionSource<FollowerLogAppendResult>(TaskCreationOptions.RunContinuationsAsynchronously);
        var header = Header with { GroupId = group.GroupId, Term = 2 };
        var transport = new FixedReply { Term = ulong.CreateChecked(replyTerm), Last = ulong.CreateChecked(size) };
        await using var sender = new ReplicaFollowerSender(transport, "n2", in header, 0, 0, HangGuard)
        {
            TimeProvider = group.Time,
            ReplicaIndex = 1,
            ReplyObserver = (slot, reply) =>
            {
                group.State.RecordFollowerReply(slot, in reply, expectedLeaderTerm: header.Term);
                _ = observed.TrySetResult(reply);
            },
        };

        if (replyTerm < 2)
            group.Time.Advance(Options.ElectionTimeout);

        if (size == 0)
        {
            _ = await Assert.That(sender.TryEnqueueHeartbeat(0)).IsTrue();
        }
        else
        {
            foreach (var task in Queue(sender, group.GroupId, size))
                _ = await NodeAsyncAssert.ThrowsAnyAsync<InvalidOperationException>(task, HangGuard, TimeProvider.System, token);
        }

        var reply = await BoundedAsync(observed.Task, token);
        _ = await Assert.That((reply.Success, reply.CurrentTerm, reply.RefusalCode)).IsEqualTo((false, ulong.CreateChecked(replyTerm), FollowerLogRefusal.StaleTerm));
        _ = await Assert.That(sender.CommitRetryState.Failures).IsEqualTo(1);
        var retired = await election.StepAsync(token);
        _ = await Assert.That(retired).IsEqualTo(new ElectionOutcome(ElectionEvent.SteppedDown, Math.Max(2UL, ulong.CreateChecked(replyTerm))));
        _ = await Assert.That(group.State.HasAuthority).IsFalse();
        group.Time.Advance(Options.ElectionTimeout);
        _ = await Assert.That((await election.StepAsync(token)).Event).IsEqualTo(ElectionEvent.Authorized);
        _ = await Assert.That((await group.Log.GetStatusAsync(token)).CurrentTerm).IsGreaterThan(retired.Term);
    }

    /// <summary>Checks that earlier log mismatch cannot refresh contact.</summary>
    /// <param name="size">Size of the test input.</param>
    /// <param name="token">Cancels the scenario.</param>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    [Arguments(0)]
    [Arguments(1)]
    [Arguments(2)]
    public async Task EarlierLogMismatchCannotRefreshContact(int size, CancellationToken token)
    {
        var header = Header with { GroupId = "a", Term = 2 };
        var transport = new FixedReply { Term = 1, Last = 0, Refusal = FollowerLogRefusal.LogMismatch };
        var observed = new TaskCompletionSource<FollowerLogAppendResult>(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var sender = new ReplicaFollowerSender(transport, "n2", in header, 0, 0, HangGuard)
        {
            TimeProvider = TimeProvider.System,
            ReplyObserver = (_, response) => observed.TrySetResult(response),
        };
        if (size == 0)
        {
            _ = await Assert.That(sender.TryEnqueueHeartbeat(0)).IsTrue();
        }
        else
        {
            foreach (var task in Queue(sender, header.GroupId, size))
                _ = await NodeAsyncAssert.ThrowsAnyAsync<InvalidOperationException>(task, HangGuard, TimeProvider.System, token);
        }

        var reply = await BoundedAsync(observed.Task, token);
        _ = await Assert.That((reply.Success, reply.CurrentTerm, reply.RefusalCode)).IsEqualTo((false, 1UL, FollowerLogRefusal.StaleTerm));
    }

    /// <summary>Checks that short prefix cannot confirm heartbeat delivery.</summary>
    /// <param name="token">Cancels the scenario.</param>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task ShortPrefixCannotConfirmHeartbeat(CancellationToken token)
    {
        var wire = new FixedReply { Term = Header.Term, Last = 4 };
        var observed = new TaskCompletionSource<FollowerLogAppendResult>(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var sender = new ReplicaFollowerSender(wire, "n2", in Header, 5, Header.Term, HangGuard)
        {
            TimeProvider = TimeProvider.System,
            ReplyObserver = (_, response) => observed.TrySetResult(response),
        };
        _ = await Assert.That(sender.TryEnqueueHeartbeat(5)).IsTrue();
        var reply = await BoundedAsync(observed.Task, token);
        _ = await Assert.That((reply.Success, reply.LastLogIndex, reply.RefusalCode)).IsEqualTo((false, 4UL, FollowerLogRefusal.LogMismatch));
        _ = await Assert.That(sender.CommitRetryState.Failures).IsEqualTo(1);
    }

    private static async Task VerifyReorderedRepliesAsync(
        ReplicaCommitQuorum a, ReplicaCommitQuorum b, ReplicaDurableAcknowledgement[] replies, int size, ulong last)
    {
        for (var i = size - 1; i >= 0; i--)
        {
            var index = ulong.CreateChecked(i) + 1;
            var reply = replies[i];
            _ = await Assert.That(a.TryRecord(1, in reply, Mutation("a", index))).IsFalse();
            _ = await Assert.That(b.TryRecord(1, in reply, Mutation("b", index))).IsTrue();

            // Filling the first gap consumes the buffered suffix. Its duplicate is then
            // behind the contiguous prefix, unlike a duplicate of the current or a future index.
            var prefix = i == 0 ? last : 0UL;
            _ = await Assert.That(b.MatchIndexFor(1)).IsEqualTo(prefix);
            var version = b.ProgressVersion;
            _ = await Assert.That(b.TryRecord(1, in reply, Mutation("b", index))).IsEqualTo(index >= prefix);
            _ = await Assert.That(b.ProgressVersion).IsEqualTo(version);
            _ = await Assert.That(b.MatchIndexFor(1)).IsEqualTo(prefix);
            _ = await Assert.That(b.FindCommitIndex(0, last)).IsEqualTo(prefix);
        }
    }

    private static Task<ReplicaDurableAcknowledgement>[] Queue(ReplicaFollowerSender sender, string group, int size)
    {
        var results = new Task<ReplicaDurableAcknowledgement>[size];
        for (var i = 0; i < size; i++)
            results[i] = sender.EnqueueAsync(Mutation(group, ulong.CreateChecked(i) + 1), ulong.CreateChecked(i), i == 0 ? 0UL : 2UL, 0, false);

        sender.StartPending();
        return results;
    }

    private static PreparedReplicaMutation Mutation(string group, ulong index) =>
        new(
            new ReplicaOperationIdentity(group, "scope", $"op-{index}", new byte[] { byte.CreateTruncating(index) }),
            2,
            index,
            new ReplicaMutationPayload(new byte[] { byte.CreateTruncating(index) }, new byte[] { 1 }, 4));

    [Immutable]
    private sealed class FixedReply : IReplicaRpcGateway
    {
        internal required ulong Term { get; init; }
        internal required ulong Last { get; init; }
        internal string? Refusal { get; init; }

        public Task<FollowerLogAppendResult> AppendEntriesAsync(string nodeId, ReplicaRpcHeader header, FollowerBatch batch, CancellationToken cancellationToken) =>
            Task.FromResult(new FollowerLogAppendResult(Refusal == null, Refusal ?? string.Empty, Term, Last));
    }
}
