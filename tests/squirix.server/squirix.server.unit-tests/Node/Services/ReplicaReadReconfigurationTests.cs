using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Errors;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using TUnit.Mocks;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Exercises same-term read confirmation while n4 replaces n3 beside n1 and n2.</summary>
public sealed class ReplicaReadReconfigurationTests : ServerUnitTestBase
{
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    /// <summary>Closing each pipeline fences its readers even if the transport delivers its replies to the old observer later.</summary>
    /// <param name="fresh">Whether the newly admitted voter also answers the final read.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task LateRepliesCannotCrossVotingChanges(bool fresh, CancellationToken token)
    {
        var group = Guid.NewGuid();
        var operation = Guid.NewGuid();
        var plan = new CatalogLearnerPlan(operation, group, "n4", "n3");
        var assignment = new CatalogLearnerAssignment(plan, 8, new CatalogLearnerProof(group, operation, 2, 8), 9);
        var stable = ReplicaVotingConfiguration.Stable(3);
        var status = new FollowerLogStatus(group.ToString("N"), default, 1, 2, "n1", 9, 2, 9, 9, FollowerLogReadiness.Ready, GroupMemberState.Complete)
        {
            VotingConfiguration = new ReplicaVotingRecord(1, 1, ["n1", "n2", "n3"], in stable),
        };

        await using var old = new PendingRead(in status, token);
        await old.WaitForHeartbeatsAsync(token);
        await old.RetireAsync(token);

        status = Advance(in status, assignment);
        await using var joint = new PendingRead(in status, token);
        await joint.WaitForHeartbeatsAsync(token);
        await old.DeliverAllAsync(token);
        await joint.DeliverAsync("n3", token);
        await joint.RetireAsync(token);

        status = Advance(in status, assignment);
        await using var final = new PendingRead(in status, token);
        await final.WaitForHeartbeatsAsync(token);
        await joint.DeliverAllAsync(token);
        await final.DeliverAsync("n3", token);
        if (fresh)
        {
            await final.DeliverAsync("n4", token);
            _ = await Assert.That(await final.Read.WaitAsync(HangGuard, TimeProvider.System, token)).IsEqualTo(status.CommitIndex);
        }
        else
        {
            await final.RetireAsync(token);
        }

        await final.DeliverAllAsync(token);
    }

    private static FollowerLogStatus Advance(in FollowerLogStatus status, CatalogLearnerAssignment assignment)
    {
        var next = ReplicaVotingChange.Next(assignment, in status, "n1")!;
        return status with { VotingConfiguration = next, LastLogIndex = next.Index, LastAppliedIndex = next.Index, CommitIndex = next.Index };
    }

    private sealed class PendingRead : IAsyncDisposable, IReplicaRpcGateway
    {
        private readonly Heartbeat[] _heartbeats;
        private readonly string[] _members;
        private readonly ReplicaGroupCommitPipeline _pipeline;

        internal PendingRead(in FollowerLogStatus status, CancellationToken token)
        {
            var record = status.VotingConfiguration!;
            _members = [.. record.Members];
            _heartbeats = new Heartbeat[_members.Length - 1];
            for (var i = 0; i < _heartbeats.Length; i++)
                _heartbeats[i] = new Heartbeat();

            var rounds = new ReplicaReadIndexRound(status.CurrentTerm, record.Voting, 0);
            var header = new ReplicaRpcHeader(status.GroupId, status.TopologyFingerprint, 1, status.CurrentTerm, "n1", "n1") { EffectiveVoting = record };
            var timing = new ReplicaFollowerSenders.SenderTiming(HangGuard, TimeSpan.FromMilliseconds(10), TimeProvider.System)
            {
                Replies = (slot, _) => _heartbeats[slot - 1].Observed.TrySetResult(),
            };
            var gateway = rounds.Observing(this, _members, in header);
            var senders = ReplicaFollowerSenders.Create(gateway, _members, 0, in status, in header, in timing, static _ => { });
            var lagging = new ReplicaLaggingFollowers(status.GroupId, new ReplicaEligibility(_members.Length), new ReplicaRepairQueue(_members.Length), NullLogger.Instance);
            var applier = new ReplicaGroupApplier(new ReplicaOwnerTestKit.StubCache(), NullLogger.Instance);
            _pipeline = new ReplicaGroupCommitPipeline(applier, IFollowerLog.Mock(MockBehavior.Strict).Object, senders, ("n1", 0), lagging, in status, status.CurrentTerm)
            {
                ReadIndex = rounds,
            };
            Read = _pipeline.ConfirmReadIndexAsync(token).AsTask();
        }

        internal Task<ulong> Read { get; }

        public Task<FollowerLogAppendResult> AppendEntriesAsync(string nodeId, ReplicaRpcHeader header, FollowerBatch batch, CancellationToken cancellationToken)
        {
            // A sender can outlive its shutdown budget when the transport ignores cancellation.
            var beat = _heartbeats[Array.IndexOf(_members, nodeId) - 1];
            _ = beat.Arrived.TrySetResult();
            return beat.Answer.Task;
        }

        public async ValueTask DisposeAsync()
        {
            foreach (var beat in _heartbeats)
                _ = beat.Answer.TrySetCanceled();

            _ = await _pipeline.CloseAsync();
        }

        internal async Task DeliverAllAsync(CancellationToken token)
        {
            foreach (var beat in _heartbeats)
                await DeliverAsync(beat, token);
        }

        internal Task DeliverAsync(string node, CancellationToken token) => DeliverAsync(_heartbeats[Array.IndexOf(_members, node) - 1], token);

        internal async Task RetireAsync(CancellationToken token)
        {
            _ = await Assert.That(await _pipeline.CloseAsync()).IsNull();
            var failure = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(Read, HangGuard, TimeProvider.System, token);
            _ = await Assert.That((failure.StatusCode, failure.Message)).IsEqualTo((FrameStatus.Unavailable, ServerOpContract.ReadQuorumUnconfirmedDetail));
        }

        internal async Task WaitForHeartbeatsAsync(CancellationToken token)
        {
            foreach (var beat in _heartbeats)
                await beat.Arrived.Task.WaitAsync(HangGuard, TimeProvider.System, token);
        }

        private Task DeliverAsync(Heartbeat beat, CancellationToken token)
        {
            _ = beat.Answer.TrySetResult(new FollowerLogAppendResult(true, string.Empty, _pipeline.Term, _pipeline.NextLogIndex - 1));
            return beat.Observed.Task.WaitAsync(HangGuard, TimeProvider.System, token);
        }

        private sealed class Heartbeat
        {
            internal TaskCompletionSource<FollowerLogAppendResult> Answer { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

            internal TaskCompletionSource Arrived { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

            internal TaskCompletionSource Observed { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        }
    }
}
