using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.ProtocolModel;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

public sealed partial class RangeServingResponseTests
{
    /// <summary>Same voters, term, index and payload. The groups differ only by ID at the quorum boundary.</summary>
    /// <param name="rf">The number of voters in each configuration.</param>
    /// <param name="joint">Whether the read requires both majorities.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(3, false)]
    [Arguments(3, true)]
    [Arguments(5, false)]
    [Arguments(5, true)]
    public async Task IsolatedQuorumsMatchTheResponseHistory(int rf, bool joint, CancellationToken token)
    {
        var trace = new RangeResponseTrace();
        var membership = ReadChecks.Membership(rf, joint);
        var (config, voters, outgoing, incoming) = membership;
        var a = Write(Source, 2, 1, 1, 4, "set-left", "v");
        var b = a with { Group = Target, Key = "other", Operation = "set-right" };
        var first = Prepare(a);
        var second = Prepare(b);
        var left = new ReplicaCommitQuorum(in config, 3);
        var right = new ReplicaCommitQuorum(in config, 3);
        var leftReplies = new List<RangeResponseReply>();
        var rightReplies = new List<RangeResponseReply>();
        foreach (var item in new[] { a, b })
        {
            _ = await Assert.That(trace.Establish(item.Group, item.Term, item.Configuration, in voters[0], outgoing, incoming)).IsTrue();
            _ = await Assert.That(trace.Serve(Cache, item.Key, item.Group, item.Epoch)).IsTrue();
        }

        // Hold one shared vote back. In joint mode the old majority is already present.
        for (var i = 0; i < rf / 2; i++)
        {
            ReadChecks.Record(voters, left, first, leftReplies, a, i);
            ReadChecks.Record(voters, right, second, rightReplies, b, i);
        }

        if (joint)
        {
            ReadChecks.Record(voters, left, first, leftReplies, a, rf - 1);
            ReadChecks.Record(voters, right, second, rightReplies, b, rf - 1);
        }

        var last = joint ? rf : rf / 2;
        _ = await Assert.That(left.TryRecord(last, Ack(first) with { GroupId = second.GroupId }, first)).IsFalse();
        _ = await Assert.That(left.TryRecord(last, Ack(first) with { Term = 1 }, first)).IsFalse();
        leftReplies.Add(new RangeResponseReply(a with { Group = Target }, voters[last], a.Term, true));
        leftReplies.Add(new RangeResponseReply(a, voters[last], 1, true));
        leftReplies.Add(leftReplies[0]);
        _ = await Assert.That(trace.Apply(a, in voters[0], [.. leftReplies])).IsFalse();
        _ = await Assert.That(left.FindCommitIndex(3, 4)).IsEqualTo(3UL);

        ReadChecks.Record(voters, right, second, rightReplies, b, last);
        _ = await Assert.That(right.FindCommitIndex(3, 4)).IsEqualTo(4UL);
        _ = await Assert.That(trace.Apply(b, in voters[0], [.. rightReplies])).IsTrue();
        _ = await Assert.That(trace.Acknowledge(b)).IsTrue();
        _ = await Assert.That(trace.Acknowledge(a)).IsFalse();
        _ = await Assert.That(left.FindCommitIndex(3, 4)).IsEqualTo(3UL);
        ReadChecks.Record(voters, left, first, leftReplies, a, last);
        _ = await Assert.That(left.FindCommitIndex(3, 4)).IsEqualTo(4UL);
        _ = await Assert.That(trace.Apply(a, in voters[0], [.. leftReplies])).IsTrue();
        await ReadChecks.VerifyReadRoundsAsync(trace, membership, a, rf, joint, token);
    }

    private static class ReadChecks
    {
        internal static (ReplicaVotingConfiguration Config, RangeResponseVoter[] All, RangeResponseVoter[] Old, RangeResponseVoter[] New) Membership(int rf, bool joint)
        {
            var count = joint ? rf + 1 : rf;
            var voters = new RangeResponseVoter[count];
            for (var i = 0; i < count; i++)
                voters[i] = new RangeResponseVoter(new Guid(i + 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0), 1);
            var members = (1UL << rf) - 1;
            var incoming = voters[..rf];
            if (joint)
                incoming[^1] = voters[rf];
            var next = joint ? members ^ (1UL << (rf - 1)) ^ (1UL << rf) : members;
            return (new ReplicaVotingConfiguration(count, members, next), voters, voters[..rf], incoming);
        }

        internal static void Record(
            RangeResponseVoter[] voters,
            ReplicaCommitQuorum ledger,
            PreparedReplicaMutation mutation,
            List<RangeResponseReply> logged,
            RangeResponseRound item,
            int slot)
        {
            var ack = Ack(mutation);
            logged.Add(new RangeResponseReply(item, voters[slot], ack.Term, ack is { IsDurable: true, IsReady: true }));
            if (!ledger.TryRecord(slot, in ack, mutation))
                throw new InvalidOperationException("The selected voter did not acknowledge the exact mutation.");
        }

        internal static async Task VerifyReadRoundsAsync(
            RangeResponseTrace trace,
            (ReplicaVotingConfiguration Config, RangeResponseVoter[] All, RangeResponseVoter[] Old, RangeResponseVoter[] New) membership,
            RangeResponseRound a,
            int rf,
            bool joint,
            CancellationToken token)
        {
            var (config, voters, _, _) = membership;
            var last = joint ? rf : rf / 2;
            var reads = new ReplicaReadIndexRound(2, in config, 0);
            var old = reads.Ticket();
            var read = a with { Sequence = 3, Operation = "read", Value = null };
            _ = await Assert.That(trace.InvokeRead(Cache, Key, read.Operation, 2)).IsTrue();
            var task = StartReadAsync(reads, token);
            var ticket = reads.Ticket();
            _ = await Assert.That(ticket).IsGreaterThan(old);
            var replies = new List<RangeResponseReply> { new(read, voters[0], 2, true) };
            for (var i = 1; i < rf / 2; i++)
                Receive(i, ticket, 2);
            if (joint)
                Receive(rf - 1, ticket, 2);
            Receive(last, old, 2);
            Receive(last, ticket, 1);
            Receive(joint ? rf - 1 : 0, ticket, 2);
            _ = await Assert.That(trace.Read(read, in voters[0], [.. replies], 4, "v")).IsFalse();
            _ = await Assert.That(task.IsCompleted).IsFalse();
            Receive(last, ticket, 2);
            var index = await task.WaitAsync(TimeSpan.FromSeconds(2), TimeProvider.System, token);
            _ = await Assert.That(index).IsEqualTo(4UL);
            _ = await Assert.That(trace.Read(read, in voters[0], [.. replies], index - 1, "v")).IsFalse();
            _ = await Assert.That(trace.Read(read, in voters[0], [.. replies], index, "v")).IsTrue();

            // A higher term learned even through a late RPC ends this tenure. Old votes cannot restore it.
            var late = read with { Sequence = 5, Operation = "late" };
            _ = await Assert.That(trace.InvokeRead(Cache, Key, late.Operation, 4)).IsTrue();
            var failed = reads.ConfirmAsync(4UL, static value => value, static _ => { }, token).AsTask();
            reads.Observe(ticket, last, new FollowerLogAppendResult(true, string.Empty, 3, 0));
            var error = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(failed, TimeSpan.FromSeconds(2), TimeProvider.System, token);
            _ = await Assert.That(error.StatusCode).IsEqualTo(FrameStatus.FailedPrecondition);
            var all = new List<RangeResponseReply> { new(read, voters[last], 3, true) };
            foreach (var voter in voters)
                all.Add(new RangeResponseReply(late, voter, 2, true));
            _ = await Assert.That(trace.Read(late, in voters[0], [.. all], index, "v")).IsFalse();
            await VerifyReplacementAsync(trace, membership, late, all, token);
            return;

            void Receive(int slot, long sent, ulong term)
            {
                reads.Observe(sent, slot, new FollowerLogAppendResult(true, string.Empty, term, 0));
                replies.Add(new RangeResponseReply(sent == ticket ? read : read with { Sequence = 1 }, voters[slot], term, true));
            }
        }

        private static Task<ulong> StartReadAsync(ReplicaReadIndexRound reads, CancellationToken token) =>
            reads.ConfirmAsync(4UL, static index => index, static _ => { }, token).AsTask();

        private static async Task VerifyReplacementAsync(
            RangeResponseTrace trace,
            (ReplicaVotingConfiguration Config, RangeResponseVoter[] All, RangeResponseVoter[] Old, RangeResponseVoter[] New) membership,
            RangeResponseRound late,
            List<RangeResponseReply> all,
            CancellationToken token)
        {
            var (config, voters, outgoing, incoming) = membership;
            _ = await Assert.That(trace.Establish(Source, 3, 1, in voters[1], outgoing, incoming)).IsTrue();
            var retry = late with { Term = 3, Sequence = 6, Index = 5 };
            var replacement = new ReplicaReadIndexRound(3, in config, 1);
            var next = replacement.ConfirmAsync(5UL, static value => value, static _ => { }, token).AsTask();
            all.Clear();
            for (var i = 0; i < voters.Length; i++)
            {
                if (i != 1)
                    replacement.Observe(replacement.Ticket(), i, new FollowerLogAppendResult(true, string.Empty, 3, 0));
                all.Add(new RangeResponseReply(retry, voters[i], 3, true));
            }

            var after = await next.WaitAsync(TimeSpan.FromSeconds(2), TimeProvider.System, token);
            _ = await Assert.That(after).IsEqualTo(5UL);
            _ = await Assert.That(trace.Read(retry, in voters[1], [.. all], after, "v")).IsTrue();
        }
    }
}
