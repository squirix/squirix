using System;
using System.Security.Cryptography;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Adapters.Wire.Replication;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.ClusterRuntime.Transport;
using Squirix.Server.Composition;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Hosting;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.TestKit.Networking;
using Squirix.Server.TestKit.Replication;
using Squirix.Testing;
using Squirix.Testing.ServerHosting.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>Exercises concurrent Raft calls on a single authenticated peer connection.</summary>
public sealed class ReplicaHeartbeatTests : NodeIntegrationTestBase
{
    private const string Group = CatalogLogCommand.GroupId;
    private const string Leader = "node-a";
    private const string Peer = "node-b";
    private const ulong Term = 2;

    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(10);

    /// <summary>A heartbeat renews contact while the same TLS session still owes the leader an append reply.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public Task TlsHeartbeatPassesBlockedAppend(CancellationToken token) => CheckContactAsync(false, token);

    /// <summary>The next append waits behind the preceding commit marker without silencing the leader.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public Task TlsHeartbeatPassesBlockedCommit(CancellationToken token) => CheckContactAsync(true, token);

    private static async Task CheckAppendAsync(
        ReplicaRpcGateway gateway,
        ReplicaRpcHeader header,
        StallableFollowerLogFaultHooks stall,
        FakeTimeProvider clock,
        ReplicaGroupState state,
        PartitionFabric fabric,
        CancellationToken token)
    {
        stall.StallNextFrameWrite();
        var append = gateway.AppendEntriesAsync(Peer, header, LeaderEntry(), token);
        try
        {
            await WaitForBlockedWriteAsync(stall, append, token);
            var halfTimeout = state.Options.ElectionTimeout / 2;
            clock.Advance(halfTimeout);
            var reply = await gateway.HeartbeatAsync(Peer, header, token).WaitAsync(HangGuard, TimeProvider.System, token);
            _ = await Assert.That(reply).IsEqualTo(Term);

            // The warmup contact has expired. Only the heartbeat can keep the leader current.
            clock.Advance(halfTimeout + (halfTimeout / 2));
            _ = await Assert.That(state.HasRecentLeaderContact(state.Options.ElectionTimeout)).IsTrue();
            _ = await Assert.That(append.IsCompleted).IsFalse();
            _ = await Assert.That(stall.Flushed.IsCompleted).IsFalse();
            _ = await Assert.That(fabric[Leader, Peer].AcceptedConnections).IsEqualTo(1L);
        }
        finally
        {
            stall.Release();
        }

        var result = await append.WaitAsync(HangGuard, TimeProvider.System, token);
        _ = await Assert.That(result.Success).IsTrue().Because(result.RefusalCode);
        _ = await Assert.That(result.LastLogIndex).IsEqualTo(2UL);
        _ = await Assert.That(stall.Flushed.IsCompletedSuccessfully).IsTrue();
        _ = await Assert.That(await gateway.HeartbeatAsync(Peer, header, token)).IsEqualTo(0UL);
    }

    private static async Task CheckCommitAsync(
        IFollowerLog log,
        ReplicaRpcGateway gateway,
        ReplicaRpcHeader header,
        StallableFollowerLogFaultHooks stall,
        FakeTimeProvider clock,
        ReplicaGroupState state,
        CancellationToken token)
    {
        var entry = LeaderEntry() with { LeaderCommitIndex = 2 };
        var accepted = await gateway.AppendEntriesAsync(Peer, header, entry, token);
        _ = await Assert.That(accepted.Success).IsTrue().Because(accepted.RefusalCode);
        var before = await log.GetStatusAsync(token);
        _ = await Assert.That(before.CommitHint).IsEqualTo(2UL);
        _ = await Assert.That(before.CommitIndex).IsLessThan(2UL);
        stall.StallNextMetaWrite();
        var commit = log.AdvanceCommitAsync(before.CommitHint, token);
        Task<FollowerLogAppendResult> queued;
        try
        {
            await stall.Entered.WaitAsync(HangGuard, TimeProvider.System, token);
            queued = gateway.AppendEntriesAsync(Peer, header, new FollowerBatch([], Leader, Term, 2, Term, 2), token);
            clock.Advance(state.Options.ElectionTimeout / 2);
            var reply = await gateway.HeartbeatAsync(Peer, header, token).WaitAsync(HangGuard, TimeProvider.System, token);
            _ = await Assert.That(reply).IsEqualTo(Term);
            clock.Advance(state.Options.ElectionTimeout * 0.75);
            _ = await Assert.That(state.HasRecentLeaderContact(state.Options.ElectionTimeout)).IsTrue();
            _ = await Assert.That((commit.IsCompleted, queued.IsCompleted)).IsEqualTo((false, false));
        }
        finally
        {
            stall.Release();
        }

        _ = await Assert.That((await commit.WaitAsync(HangGuard, TimeProvider.System, token)).Success).IsTrue();
        _ = await Assert.That((await queued.WaitAsync(HangGuard, TimeProvider.System, token)).Success).IsTrue();
        _ = await Assert.That((await log.GetStatusAsync(token)).CommitIndex).IsEqualTo(2UL);
        _ = await Assert.That(await gateway.HeartbeatAsync(Peer, header, token)).IsEqualTo(0UL);
    }

    private static async Task WaitForBlockedWriteAsync(StallableFollowerLogFaultHooks stall, Task<FollowerLogAppendResult> append, CancellationToken token)
    {
        _ = await Task.WhenAny(stall.Entered, append).WaitAsync(HangGuard, TimeProvider.System, token);
        if (append.IsCompleted)
            Assert.Fail($"Append finished before the journal barrier: {(await append).RefusalCode}");

        _ = await Assert.That(stall.UsesThreadPool).IsFalse();
    }

    private static FollowerBatch LeaderEntry()
    {
        const ulong index = 2;
        var record = new ReplicaLogRecord(
            index,
            Term,
            ReplicaLeaderOperationId.Create(Term, index),
            ReplicaLeaderOperationId.OperationScope,
            ReplicaLeaderOperationId.Fingerprint(Group, Term),
            GroupRecordKinds.LeaderTerm,
            string.Empty,
            default,
            ReplicaLeaderOperationId.MutationKind,
            default,
            ReplicaOutcomeCodec.NotApplied,
            0,
            DateTime.UnixEpoch.Ticks,
            0);
        return new FollowerBatch([FollowerLogEntry.Of(in record)], Leader, Term, 1, 1, 0);
    }

    private static IntegrationStartOptions Receiver(ReplicaGroupRegistry registry, PartitionFabric fabric, ReplicaVotingRecord voting) => new()
    {
        FoundationOnly = true,
        PartitionFabric = fabric,
        ServicesConfigure = services => services.RemoveAll<SquirixReplicationServiceAdapter>().AddSingleton(sp => new SquirixReplicationServiceAdapter(
            sp.Require<TopologyOptions>(),
            sp.Require<MtlsOptions>(),
            sp.Require<VerifiedPeerCertificates>(),
            registry,
            new Members(voting))),
    };

    private async Task CheckContactAsync(bool blockCommit, CancellationToken token)
    {
        using var directory = new TempDirectory("squirix-heartbeat");
        using var stall = new StallableFollowerLogFaultHooks();
        var clock = new FakeTimeProvider();
        var configuration = ReplicaVotingConfiguration.Stable(3);
        var voting = new ReplicaVotingRecord(1, 1, [Leader, Peer, "node-c"], in configuration);
        var digest = SHA256.HashData("heartbeat-genesis"u8);
        var options = new FollowerLogOptions { LocalNodeId = Peer, FaultHooks = stall, TimeProvider = TimeProvider.System, ShutdownTimeProvider = TimeProvider.System };
        await using var registry = new ReplicaGroupRegistry(directory, [Group], voting.Members.Length, digest, 1, NullLoggerFactory.Instance, options)
        {
            ElectionClock = clock,
            ExplicitMetadataGenesis = true,
            MetadataGenesisVoters = voting.Members,
            EntryPolicy = new ReplicaEntryPolicy(new Guid(digest.AsSpan(0, 16))),
        };
        await registry.OpenAsync(token);
        var state = registry.StateFor(Group);
        state.SetElectionDriven(true);

        // Only the two endpoints of the RPC run. No background election or replication loop can renew contact.
        await using var fabric = new PartitionFabric();
        await using var cluster = CreateCluster([new ClusterNode(Leader, GetNextHttpUri()), new ClusterNode(Peer, GetNextHttpUri())]);
        var sender = await cluster.StartNodeAsync(Leader, new IntegrationStartOptions { FoundationOnly = true, PartitionFabric = fabric }, token);
        _ = await cluster.StartNodeAsync(Peer, Receiver(registry, fabric, voting), token);
        var gateway = sender.GetRequiredService<ReplicaRpcGateway>();
        var header = new ReplicaRpcHeader(Group, digest, 1, Term, Leader, Leader) { EffectiveVotingBytes = ReplicaVotingRecordCodec.Encode(voting) };
        var warmup = await gateway.AppendEntriesAsync(Peer, header, new FollowerBatch([], Leader, Term, 1, 1, 0), token);
        _ = await Assert.That(warmup.Success).IsTrue().Because(warmup.RefusalCode);

        if (blockCommit)
        {
            _ = await Assert.That(registry.TryGetLog(Group, out var local)).IsTrue();
            var log = await Assert.That(local).IsNotNull();
            await CheckCommitAsync(log, gateway, header, stall, clock, state, token);
            _ = await Assert.That(fabric[Leader, Peer].AcceptedConnections).IsEqualTo(1L);
            return;
        }

        await CheckAppendAsync(gateway, header, stall, clock, state, fabric, token);
    }

    private sealed class Members : IReplicaMembership
    {
        private readonly ReplicaVotingRecord _voting;

        internal Members(ReplicaVotingRecord voting)
        {
            _voting = voting;
        }

        public bool IsMember(string groupId, string nodeId) => string.Equals(groupId, Group, StringComparison.Ordinal) && _voting.CanVote(nodeId);
    }
}
