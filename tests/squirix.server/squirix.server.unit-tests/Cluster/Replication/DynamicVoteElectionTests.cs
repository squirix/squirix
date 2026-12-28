using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit.Replication;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using TUnit.Mocks;
using TUnit.Mocks.Arguments;
using TUnit.Mocks.Generated;
using static Squirix.Server.UnitTests.Support.ElectionTestDoubles;

namespace Squirix.Server.UnitTests.Cluster.Replication;

/// <summary>Exercises real election rounds using voting configurations recovered from the follower log.</summary>
public sealed class DynamicVoteElectionTests
{
    private static readonly string[] Three = ["n2", "n1", "n3"];

    /// <summary>The election uses the latest durable voter sets, including an uncommitted joint entry.</summary>
    /// <param name="answering">The one other member granting votes.</param>
    /// <param name="wins">Whether it shares both voter sets with the candidate.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments("n2", true)]
    [Arguments("n3", false)]
    [Arguments("n4", false)]
    public async Task DurableJointVotesUseBothSets(string answering, bool wins, CancellationToken cancellationToken)
    {
        var votes = new ScriptedVotes(call =>
        {
            var term = call.PreVote ? 0UL : call.Term;
            return string.Equals(call.NodeId, answering, StringComparison.Ordinal) ? new FollowerLogVoteResult(true, string.Empty, term) : null;
        });
        await using var scope = await OpenAsync("n2", 3, votes);
        await SeedStableVotingAsync(scope.Log, cancellationToken);
        await AppendVotingAsync(scope.Log, 2, 0b0_1011, cancellationToken);
        var election = CreateElection(scope, Three);
        _ = await election.StepAsync(cancellationToken);
        scope.Time.Advance(Options.ElectionTimeout);

        var outcome = await election.StepAsync(cancellationToken);

        _ = await Assert.That(outcome.Event).IsEqualTo(wins ? ElectionEvent.Authorized : ElectionEvent.PreVoteLost);
        _ = await Assert.That(CountTarget(votes, "n4")).IsGreaterThan(0);
        _ = await Assert.That(CountTarget(votes, "n5")).IsEqualTo(0);
    }

    /// <summary>Replies admitted under a replaced configuration cannot begin a vote.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ReplacedPreVoteRoundCannotElect(CancellationToken cancellationToken)
    {
        var sent = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var reply = new TaskCompletionSource<FollowerLogVoteResult>(TaskCreationOptions.RunContinuationsAsynchronously);
        var expectations = IReplicaVoteGateway.Mock(MockBehavior.Strict);
        _ = expectations.PreVoteAsync(Arg.Any<string>(), Arg.Any<ReplicaRpcHeader>(), Arg.Any<ulong>(), Arg.Any<ulong>(), Arg.Any<CancellationToken>())
                        .ReturnsAsync((node, _, _, _, _) =>
                         {
                             if (!string.Equals(node, "n3", StringComparison.Ordinal))
                                 return Task.FromResult(new FollowerLogVoteResult(false, RefusalCodes.StaleLog, 1));

                             _ = sent.TrySetResult();
                             return reply.Task;
                         });
        await using var scope = await OpenAsync("n2", 3, new ReplicaVoteGatewayWithDefaults(expectations.Object));
        await SeedStableVotingAsync(scope.Log, cancellationToken);
        var election = CreateElection(scope, Three);
        _ = await election.StepAsync(cancellationToken);
        scope.Time.Advance(Options.ElectionTimeout);

        var pending = election.StepAsync(cancellationToken);
        await sent.Task.WaitAsync(TimeSpan.FromSeconds(10), TimeProvider.System, cancellationToken);
        await AppendVotingAsync(scope.Log, 2, 0b0_1011, cancellationToken);
        _ = reply.TrySetResult(new FollowerLogVoteResult(true, string.Empty, 1));

        _ = await Assert.That((await pending).Event).IsEqualTo(ElectionEvent.PreVoteLost);
        _ = await Assert.That(scope.Leadership.Calls).IsEqualTo(string.Empty);
        _ = await Assert.That((await scope.Log.GetStatusAsync(cancellationToken)).CurrentTerm).IsEqualTo(1UL);
    }

    private static async Task AppendVotingAsync(FollowerLog log, ulong index, ulong newVoters, CancellationToken cancellationToken)
    {
        var voting = new ReplicaVotingConfiguration(5, 0b0_0111, newVoters);
        var config = new ReplicaVotingRecord(index, 1, ["n1", "n2", "n3", "n4", "n5"], in voting);
        var payload = new byte[ReplicaVotingRecordCodec.Measure(config)];
        ReplicaVotingRecordCodec.Write(config, payload);
        var append = new FollowerLogAppendRequest("n2", 1, index - 1, index == 1 ? 0UL : 1UL, index - 1, new[] { new FollowerLogEntry(index, 1, payload) });
        _ = await Assert.That((await log.AppendAsync(append, cancellationToken)).Success).IsTrue();
    }

    private static int CountTarget(ScriptedVotes votes, string node)
    {
        var count = 0;
        foreach (var call in votes.GetCalls())
        {
            if (string.Equals(call.NodeId, node, StringComparison.Ordinal))
                count++;
        }

        return count;
    }

    private static async Task SeedStableVotingAsync(FollowerLog log, CancellationToken cancellationToken)
    {
        await AppendVotingAsync(log, 1, 0b0_0111, cancellationToken);
        _ = await log.AdvanceCommitAsync(1, cancellationToken);
    }
}
