using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Errors;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Services;

public sealed partial class ReplicaReadIndexRoundTests
{
    /// <summary>A late higher term still revokes the tenure. It fails both the active reader and the next waiting reader.</summary>
    /// <param name="token">Cancels the scenario.</param>
    [Test]
    public async Task HigherTermFencesAllReaders(CancellationToken token)
    {
        var leader = new Leader(8);
        var header = RoundRequest.Header("left");
        var wire = new HeldGateway();
        var gateway = leader.Rounds.Observing(wire, ["n1", "n2", "n3"], in header);
        try
        {
            var first = leader.ConfirmAsync(token);
            var ticket = await leader.NextBeatAsync(token);
            var delayed = gateway.AppendEntriesAsync("n2", header, RoundRequest.Batch(true), token);
            var held = await wire.NextAsync(token);
            leader.Rounds.Observe(ticket, 2, Accepted(Term));
            _ = await Assert.That(await first.WaitAsync(HangGuard, TimeProvider.System, token)).IsEqualTo(8UL);
            leader.Commit++;
            var active = leader.ConfirmAsync(token);
            var next = await leader.NextBeatAsync(token);
            var waiting = leader.ConfirmAsync(token);
            _ = held.TrySetResult(Accepted(Term + 1));
            _ = await delayed.WaitAsync(HangGuard, TimeProvider.System, token);
            leader.Rounds.Observe(next, 2, Accepted(Term));
            foreach (var reader in new[] { active, waiting, leader.ConfirmAsync(token) })
            {
                var error = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(reader, HangGuard, TimeProvider.System, token);
                _ = await Assert.That((error.StatusCode, error.Message)).IsEqualTo((FrameStatus.FailedPrecondition, "stale-term"));
            }
        }
        finally
        {
            wire.ReleaseAll();
            leader.Rounds.Close();
        }
    }

    /// <summary>One slow shared peer and crossed response order must neither stall nor authorize the other group.</summary>
    /// <param name="replicas">Replication factor.</param>
    /// <param name="append">Whether to append the entry.</param>
    /// <param name="token">Cancels the scenario.</param>
    [Test]
    [Arguments(ThreeReplicas, false)]
    [Arguments(ThreeReplicas, true)]
    [Arguments(FiveReplicas, false)]
    [Arguments(FiveReplicas, true)]
    public async Task IsolatesSharedVoterOnHeartbeatAndAppend(int replicas, bool append, CancellationToken token)
    {
        var wire = new HeldGateway();
        var stalled = new Leader(7, replicas);
        var healthy = new Leader(11, replicas);
        var a = RoundRequest.Header("left");
        var b = RoundRequest.Header("right");
        string[] members = replicas == ThreeReplicas ? ["n1", "n2", "n3"] : ["n1", "n2", "n3", "n4", "n5"];
        var left = stalled.Rounds.Observing(wire, members, in a);
        var right = healthy.Rounds.Observing(wire, members, in b);
        var batch = RoundRequest.Batch(append);
        try
        {
            var old = left.AppendEntriesAsync("n2", a, batch, token);
            var held = await wire.NextAsync(token);
            var first = stalled.ConfirmAsync(token);
            var second = healthy.ConfirmAsync(token);
            var slow = stalled.Rounds.Ticket();
            var fast = healthy.Rounds.Ticket();
            _ = await Assert.That(slow).IsEqualTo(fast);
            var other = right.AppendEntriesAsync("n2", b, batch, token);
            var shared = await wire.NextAsync(token);
            if (replicas == FiveReplicas)
            {
                stalled.Rounds.Observe(slow, 2, Accepted(Term));
                stalled.Rounds.Observe(slow, 2, Accepted(Term));
                healthy.Rounds.Observe(fast, 3, Accepted(Term));
            }

            _ = shared.TrySetResult(Accepted(Term));
            _ = await other.WaitAsync(HangGuard, TimeProvider.System, token);
            _ = await Assert.That(await second.WaitAsync(HangGuard, TimeProvider.System, token)).IsEqualTo(11UL);

            // The late request was already on the wire when the first read arrived.
            _ = held.TrySetResult(Accepted(Term));
            _ = await old.WaitAsync(HangGuard, TimeProvider.System, token);
            stalled.Rounds.Close();
            var refusal = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(first, HangGuard, TimeProvider.System, token);
            _ = await Assert.That(refusal.Message).IsEqualTo(ServerOpContract.ReadQuorumUnconfirmedDetail);
        }
        finally
        {
            wire.ReleaseAll();
            stalled.Rounds.Close();
            healthy.Rounds.Close();
        }
    }

    /// <summary>A fresh majority belongs to the exact round and request envelope, even on a reused connection.</summary>
    /// <param name="token">Cancels the scenario.</param>
    [Test]
    public async Task RejectsMismatchedRoundIdentity(CancellationToken token)
    {
        var leader = new Leader(17);
        var expected = RoundRequest.Header("left");
        var wire = new EchoGateway();
        var gateway = leader.Rounds.Observing(wire, ["n1", "n2", "n3"], in expected);
        var read = leader.ConfirmAsync(token);
        try
        {
            var current = await leader.NextBeatAsync(token);
            leader.Rounds.Observe(current + 1, 1, Accepted(Term));
            foreach (var header in new[]
                     {
                         expected with { GroupId = "right" },
                         expected with { Term = Term - 1 },
                         expected with { ConfigurationGeneration = 2 },
                         expected with { EffectiveVotingBytes = new byte[] { 1 } },
                     })
            {
                var response = await gateway.AppendEntriesAsync("n2", header, RoundRequest.Batch(false), token).WaitAsync(HangGuard, TimeProvider.System, token);
                _ = await Assert.That(response.Success).IsFalse();
                _ = await Assert.That(response.RefusalCode).IsEqualTo(FollowerLogRefusal.TopologyMismatch);
            }

            leader.Rounds.Close();
            var failure = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(read, HangGuard, TimeProvider.System, token);
            _ = await Assert.That(failure.Message).IsEqualTo(ServerOpContract.ReadQuorumUnconfirmedDetail);
        }
        finally
        {
            leader.Rounds.Close();
        }
    }

    private static class RoundRequest
    {
        internal static FollowerBatch Batch(bool append) => new(append ? [new FollowerLogEntry(8, Term, new byte[] { 1 })] : [], "n1", Term, 7, Term, 7);

        internal static ReplicaRpcHeader Header(string group) => new(group, new byte[] { 1 }, 1, Term, "n1", "n1");
    }

    private sealed class EchoGateway : IReplicaRpcGateway
    {
        public Task<FollowerLogAppendResult> AppendEntriesAsync(string nodeId, ReplicaRpcHeader header, FollowerBatch batch, CancellationToken cancellationToken) =>
            Task.FromResult(Accepted(Term));
    }
}
