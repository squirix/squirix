using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Adapters.Wire.Replication;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Storage.Replication;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Adapters.Wire.Replication;

/// <summary>Exercises authenticated transfer requests against a seeded replica and its durable term.</summary>
public sealed class LeadershipTransferWireTests : ServerUnitTestBase
{
    /// <summary>A caught-up preferred follower must be able to take a hint before the leader retires.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task ReadyLogAloneCannotTriggerTransfer(CancellationToken token)
    {
        await using var follower = await SquirixReplicationFollowerAdapterTests.CreateFollowerScopeAsync("group", true, null, null, token, true);
        var h = follower.Header;
        var target = follower.Registry.StateFor(h.GroupId);
        var leader = new ReplicaGroupState(3, target.Options, target.Clock)
        {
            RestoreStartupPreference = true,
            PreferredInitialLeader = "node",
        };
        leader.SetElectionDriven(true);
        _ = await Assert.That(leader.BecomeLeader(h.Term)).IsTrue();
        var hint = new LeadershipTransferRequest { Header = h, Target = "node" };
        await CheckAsync(false);
        target.SetElectionDriven(true);
        target.BecomeFollower(h.Term, false);
        await CheckAsync(false);
        target.ApplyBlock.Block();
        await CheckAsync(false);
        target.ApplyBlock.Clear();
        await CheckAsync(true);
        return;

        async Task CheckAsync(bool ready)
        {
            var append = await follower.Adapter.AppendReplicaEntriesAsync(new AppendReplicaEntriesRequest { Header = h }, follower.Context);
            var decoded = AppendReplicaEntriesResponse.Parser.ParseBorrowed(append.ToByteArray());
            var reply = ReplicaRpcGateway.MapAppendResponse(decoded, 0);
            _ = await Assert.That(reply.Success).IsTrue();
            leader.RecordFollowerReply(1, in reply);
            var accepted = await follower.Adapter.TransferLeadershipAsync(hint, follower.Context);
            _ = await Assert.That(accepted.Granted).IsEqualTo(ready);
            _ = await Assert.That(leader.ElectableContacts.CanStand(1, leader.Options.ElectionTimeout)).IsEqualTo(ready);
        }
    }

    /// <summary>A voluntary hint is independent of graceful shutdown and bound to its live catalog intent.</summary>
    /// <param name="graceful">Whether graceful shutdown is separately enabled.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task VoluntaryHintRequiresItsOwnAuthorization(bool graceful, CancellationToken token)
    {
        var intent = Guid.NewGuid();
        var active = false;

        await using var follower = await SquirixReplicationFollowerAdapterTests.CreateFollowerScopeAsync(
            "group", true, null, null, token, graceful, (true, Authorized));
        var h = follower.Header;
        _ = await Assert.That(follower.Registry.TryGetLog(h.GroupId, out var log)).IsTrue();
        var voting = ReplicaVotingConfiguration.Stable(3);
        var record = new ReplicaVotingRecord(1, h.Term, [h.SenderNodeId, "node", "node-b"], in voting);
        var bytes = ReplicaVotingRecordCodec.Encode(record);
        var initial = new FollowerLogAppendRequest(h.SenderNodeId, h.Term, 0, 0, 0, new FollowerLogEntry[] { new(1, h.Term, bytes) });
        _ = await Assert.That((await log!.AppendAsync(initial, token)).Success).IsTrue();
        var state = follower.Registry.StateFor(h.GroupId);
        state.SetElectionDriven(true);
        state.BecomeFollower(h.Term, false);
        state.ApplyBlock.Assess();
        state.ObserveLeaderContact(h.SenderNodeId, h.Term);
        _ = await Assert.That(await AcceptAsync(intent)).IsFalse();
        active = true;
        _ = await Assert.That(await AcceptAsync(Guid.NewGuid())).IsFalse();
        _ = await Assert.That(await AcceptAsync(intent)).IsTrue();
        _ = await Assert.That(await AcceptAsync(intent)).IsFalse();
        _ = await Assert.That(state.Transfers.TakeTransfer(h.Term, record, out var received)).IsEqualTo("node-a");
        active = false;
        _ = await Assert.That(received!.Authorized).IsFalse();
        var ballot = new ReplicaVoteRequest { Header = h, TransferIntent = intent.ToByteArray(true), EffectiveVoting = bytes };
        var encoded = new byte[ballot.CalculateSize()];
        ballot.WriteTo(encoded);
        var parsed = ReplicaVoteRequest.Parser.ParseFrom(encoded, 0, encoded.Length);
        _ = await Assert.That(new Guid(parsed.TransferIntent!.Value.Span, true)).IsEqualTo(intent);
        _ = await Assert.That(parsed.EffectiveVoting.Span.SequenceEqual(bytes)).IsTrue();
        return;

        bool Authorized(string group, string source, string target, ulong term, Guid id)
        {
            return active && string.Equals(group, "group", StringComparison.Ordinal) && string.Equals(source, "node-a", StringComparison.Ordinal) && string.Equals(target, "node", StringComparison.Ordinal) && term == 7 && id == intent;
        }

        async Task<bool> AcceptAsync(Guid id)
        {
            var hint = new LeadershipTransferRequest
            {
                Header = h,
                Target = "node",
                EffectiveVoting = bytes,
                TransferIntent = id.ToByteArray(true),
            };
            var payload = new byte[hint.CalculateSize()];
            hint.WriteTo(payload);
            var request = LeadershipTransferRequest.Parser.ParseFrom(payload, 0, payload.Length);
            return (await follower.Adapter.TransferLeadershipAsync(request, follower.Context)).Granted;
        }
    }

    /// <summary>Rejected topology and destination claims do not consume a subsequent valid attempt.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task HintRequiresTopologyTargetAndTerm(CancellationToken cancellationToken)
    {
        await using var follower = await SquirixReplicationFollowerAdapterTests.CreateFollowerScopeAsync("group", true, null, null, cancellationToken, true);
        var h = follower.Header;
        var append = await follower.Adapter.AppendReplicaEntriesAsync(new AppendReplicaEntriesRequest { Header = h }, follower.Context);
        _ = await Assert.That(append.Success).IsTrue();
        var state = follower.Registry.StateFor(h.GroupId);
        state.SetElectionDriven(true);
        state.BecomeFollower(h.Term, false);
        state.ApplyBlock.Assess();

        _ = await Assert.That(await AcceptAsync("other")).IsFalse();
        h.ConfigurationGeneration++;
        _ = await Assert.That(await AcceptAsync("node")).IsFalse();
        h.ConfigurationGeneration--;
        var fingerprint = h.TopologyFingerprint;
        h.TopologyFingerprint = default;
        _ = await Assert.That(await AcceptAsync("node")).IsFalse();
        h.TopologyFingerprint = fingerprint;
        h.Term++;
        _ = await Assert.That(await AcceptAsync("node")).IsFalse();
        h.Term--;
        _ = await Assert.That(await AcceptAsync("node")).IsTrue();
        _ = await Assert.That(await AcceptAsync("node")).IsFalse();
        return;

        async Task<bool> AcceptAsync(string target)
        {
            return (await follower.Adapter.TransferLeadershipAsync(new LeadershipTransferRequest { Header = h, Target = target }, follower.Context)).Granted;
        }
    }

    /// <summary>A delayed hint without the current voting identity cannot consume the one accelerated campaign in its term.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task HintRequiresDurableVotingIdentity(CancellationToken token)
    {
        await using var follower = await SquirixReplicationFollowerAdapterTests.CreateFollowerScopeAsync("group", true, null, null, token, true);
        var h = follower.Header;
        _ = await Assert.That(follower.Registry.TryGetLog(h.GroupId, out var log)).IsTrue();
        var voting = ReplicaVotingConfiguration.Stable(3);
        var record = new ReplicaVotingRecord(1, h.Term, [h.SenderNodeId, "node", "node-b"], in voting);
        var entry = new FollowerLogEntry(1, h.Term, ReplicaVotingRecordCodec.Encode(record));
        var initial = new FollowerLogAppendRequest(h.SenderNodeId, h.Term, 0, 0, 0, new[] { entry });
        _ = await Assert.That((await log!.AppendAsync(initial, token)).Success).IsTrue();
        var append = await follower.Adapter.AppendReplicaEntriesAsync(new AppendReplicaEntriesRequest { Header = h }, follower.Context);
        _ = await Assert.That(append.Success).IsTrue();
        var state = follower.Registry.StateFor(h.GroupId);
        state.SetElectionDriven(true);
        state.BecomeFollower(h.Term, false);
        state.ApplyBlock.Assess();

        var staleHint = new LeadershipTransferRequest { Header = h, Target = "node" };
        _ = await Assert.That((await follower.Adapter.TransferLeadershipAsync(staleHint, follower.Context)).Granted).IsFalse();

        var changed = new ReplicaVotingRecord(record.Index, record.Term, [h.SenderNodeId, "node", "node-c"], in voting);
        var wrongHint = new LeadershipTransferRequest { Header = h, Target = "node", EffectiveVoting = ReplicaVotingRecordCodec.Encode(changed) };
        _ = await Assert.That((await follower.Adapter.TransferLeadershipAsync(wrongHint, follower.Context)).Granted).IsFalse();

        var hint = new LeadershipTransferRequest { Header = h, Target = "node", EffectiveVoting = ReplicaVotingRecordCodec.Encode(record) };
        var bytes = new byte[hint.CalculateSize()];
        hint.WriteTo(bytes);
        var parsed = LeadershipTransferRequest.Parser.ParseFrom(bytes, 0, bytes.Length);
        _ = await Assert.That(parsed.TransferIntent).IsNull();
        _ = await Assert.That((await follower.Adapter.TransferLeadershipAsync(parsed, follower.Context)).Granted).IsTrue();
    }

    /// <summary>Only the transfer opcode with the matching context waives recent contact.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task OrdinaryPreVoteIgnoresTransferClaims(CancellationToken cancellationToken)
    {
        await using var follower = await SquirixReplicationFollowerAdapterTests.CreateFollowerScopeAsync("group", true, null, null, cancellationToken, true);
        var h = follower.Header;
        var append = await follower.Adapter.AppendReplicaEntriesAsync(new AppendReplicaEntriesRequest { Header = h }, follower.Context);
        _ = await Assert.That(append.Success).IsTrue();
        var state = follower.Registry.StateFor(h.GroupId);
        state.SetElectionDriven(true);
        state.BecomeFollower(h.Term, false);
        h.LeaderNodeId = "former";
        state.ObserveLeaderContact(h.LeaderNodeId, h.Term);
        h.Term++;
        var ballot = new ReplicaVoteRequest { Header = h };
        var ordinary = await follower.Adapter.PreVoteAsync(ballot, follower.Context);
        _ = await Assert.That(ordinary.Granted).IsFalse();
        h.ConfigurationGeneration++;
        var mismatch = await follower.Adapter.PreVoteAsync(ballot, follower.Context, true);
        _ = await Assert.That(mismatch.Granted).IsFalse();
        h.ConfigurationGeneration--;
        var scoped = await follower.Adapter.PreVoteAsync(ballot, follower.Context, true);
        _ = await Assert.That(scoped.Granted).IsTrue();
        _ = await Assert.That(scoped.Term).IsEqualTo(7UL);
    }
}
