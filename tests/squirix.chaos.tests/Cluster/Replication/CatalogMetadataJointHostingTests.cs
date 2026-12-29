using System;
using System.IO;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server;
using Squirix.Server.Clustering;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Composition;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Mtls;
using Squirix.Server.TestKit.Networking;
using Squirix.Server.Utils;
using Squirix.Testing.ServerHosting.Cluster.Replication;
using Squirix.Testing.ServerHosting.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using TUnit.Core.Enums;
using static Squirix.Testing.ServerHosting.Support.CatalogTestHost;

namespace Squirix.ChaosTests.Cluster.Replication;

/// <summary>Exercises separate old and new majorities while real metadata WALs hold the same joint configuration.</summary>
[ExecutionPriority(Priority.High)]
public sealed class CatalogMetadataJointHostingTests : NodeIntegrationTestBase
{
    /// <summary>Neither half majority can re-elect or commit, while the two common voters can finish the transition.</summary>
    /// <param name="restart">Whether all hosts restart from their durable volumes during joint voting.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    [Arguments(false)]
    [Arguments(true)]
    [Timeout(180_000)]
    public async Task JointMajoritiesCannotActSeparately(bool restart, CancellationToken token)
    {
        ClusterNode[] nodes = [new("n1", GetNextHttpUri()), new("n2", GetNextHttpUri()), new("n3", GetNextHttpUri()), new("n4", GetNextHttpUri())];
        ClusterIdentity? identity = null;
        var peers = ClusterIdentity.CreatePeers(nodes, ref identity);
        using var owned = identity!;
        using var root = new TempDirectory("catalog-joint-network");
        var manifest = RangeHostingManifest.Create(Guid.NewGuid(), [Voter(peers[0], 1), Voter(peers[1], 2), Voter(peers[2], 3)]);
        var candidate = Voter(peers[3], 4);
        var path = Path.Join(root, "genesis.json");
        var operation = new MetadataReplacementOptions { OperationId = Guid.NewGuid(), CandidateNodeId = "n4", ReplacedNodeId = "n3" };
        var faults = new ReplicaNetworkFaults();
        var join = new JoinOptions
        {
            PeerAddress = candidate.PeerAddress,
            NativeAddress = candidate.NativeAddress,
            RespAddress = candidate.RespAddress,
            Seeds = [new SquirixServerPeerOptions { NodeId = peers[0].NodeId, Uri = peers[0].InterNodeUri! }],
        };

        try
        {
            await File.WriteAllBytesAsync(path, JsonSerializer.SerializeToUtf8Bytes(manifest, CatalogGenesisJsonContext.Default.GenesisManifest), token);
            await using var a = await StartVoterAsync(owned, (nodes[0], peers), path, Path.Join(root, "a"), token, configuration: (null, operation, null, faults.Bind("n1", ManualWorker.Suppress<CatalogLearnerSyncService>)));
            await using var b = await StartVoterAsync(owned, (nodes[1], peers), path, Path.Join(root, "b"), token, configuration: (null, operation, null, faults.Bind("n2", ManualWorker.Suppress<CatalogLearnerSyncService>)));
            await using var c = await StartVoterAsync(owned, (nodes[2], peers), path, Path.Join(root, "c"), token, configuration: (null, operation, null, faults.Bind("n3", ManualWorker.Suppress<CatalogLearnerSyncService>)));
            await a.Services.Require<CatalogHostState>().WaitUntilAsync(
                static view => view.Current?.Ranges is { Revision: > 0 },
                TimeSpan.FromSeconds(40),
                TimeProvider.System,
                token);
            await using var d = await StartVoterAsync(owned, (nodes[3], peers), null, Path.Join(root, "d"), token, (join, manifest.ClusterId), (null, operation, null, faults.Bind("n4", ManualWorker.Suppress<CatalogLearnerSyncService>)));
            ServerApplication[] hosts = [a, b, c, d];
            await VotingProgress.AdvanceAsync(hosts, true, token);
            var log = await WaitForJointAsync(a, token);
            var joint = (await log.GetStatusAsync(token)).VotingConfiguration!;
            if (restart)
                await RestartJointAsync(owned, (nodes, peers), hosts, (root, manifest.ClusterId), (faults, operation.OperationId, joint), token);
            else
                await TestMajoritiesAsync(hosts, (faults, operation.OperationId, joint), token);
        }
        finally
        {
            CatalogListenPorts.Return(ListenPortPool.IntegrationTests, nodes, manifest.Voters, candidate);
        }
    }

    private static async Task<ulong> IsolateJointAsync(ServerApplication[] hosts, ReplicaNetworkFaults fault, ReplicaVotingRecord joint, CancellationToken token)
    {
        // A joint quorum can still commit between reading the logs and cutting the links.
        fault.Isolate();
        await hosts.WaitUntilAsync(
            static current => Array.TrueForAll(current, static host => host.Services.Require<ReplicaGroupCommitters>().FindAuthorized(CatalogLogCommand.GroupId) == null),
            TimeSpan.FromSeconds(12),
            TimeProvider.System,
            token);
        return await ReadJointCommitAsync(hosts, joint, token);
    }

    private static async Task<ulong> ReadJointCommitAsync(ServerApplication[] hosts, ReplicaVotingRecord joint, CancellationToken token)
    {
        var commit = joint.Index;
        foreach (var host in hosts)
        {
            var log = await WaitForJointAsync(host, token);
            var status = await log.GetStatusAsync(token);
            _ = await Assert.That(ReplicaVotingRecord.Matches(joint, status.VotingConfiguration)).IsTrue();
            commit = Math.Max(commit, status.EffectiveCommitIndex);
        }

        return commit;
    }

    private static async Task RestartJointAsync(
        ClusterIdentity identity,
        (ClusterNode[] Nodes, ServerPeer[] Peers) members,
        ServerApplication[] hosts,
        (string Root, Guid ClusterId) layout,
        (ReplicaNetworkFaults Fault, Guid Operation, ReplicaVotingRecord Joint) scenario,
        CancellationToken token)
    {
        foreach (var host in hosts)
        {
            var log = await WaitForJointAsync(host, token);
            _ = await Assert.That(ReplicaVotingRecord.Matches(scenario.Joint, (await log.GetStatusAsync(token)).VotingConfiguration)).IsTrue();
        }

        var compacted = await VotingProgress.CompactAsync(hosts, scenario.Joint.Index, token);
        var read = new GetValueAsyncRequest { CacheName = "default", Key = "persisted-during-joint" };
        using (var channel = CreateBinaryChannel(members.Nodes[0].Uri))
            await VerifyWriteAsync(new CacheWireClient(channel), read.Key, token);

        var catalog = await Assert.That(hosts[0].Services.Require<CatalogHostState>().Current).IsNotNull();
        _ = await Assert.That(NativeRangeAuthority.TryResolve(catalog, read.CacheName, read.Key, out var owner)).IsTrue();
        var group = owner.Placement.StorageId;

        var ceiling = await IsolateJointAsync(hosts, scenario.Fault, scenario.Joint, token);
        var stopping = new Task[hosts.Length];
        for (var index = 0; index < hosts.Length; index++)
            stopping[index] = hosts[index].DisposeAsync().AsTask();
        await Task.WhenAll(stopping);

        // Force catalog promotion to finish before the independent data group can elect a leader.
        scenario.Fault.IsolateDataGroup(group);
        _ = scenario.Fault.Connect("n1", "n3");
        var (nodes, peers) = members;
        await using var a = await StartVoterAsync(identity, (nodes[0], peers), null, Path.Join(layout.Root, "a"), token, configuration: (null, null, null, scenario.Fault.Bind("n1", ManualWorker.Suppress<CatalogLearnerSyncService>)));
        await using var b = await StartVoterAsync(identity, (nodes[1], peers), null, Path.Join(layout.Root, "b"), token, configuration: (null, null, null, scenario.Fault.Bind("n2", ManualWorker.Suppress<CatalogLearnerSyncService>)));
        await using var c = await StartVoterAsync(identity, (nodes[2], peers), null, Path.Join(layout.Root, "c"), token, configuration: (null, null, null, scenario.Fault.Bind("n3", ManualWorker.Suppress<CatalogLearnerSyncService>)));
        await using var d = await StartVoterAsync(identity, (nodes[3], peers), null, Path.Join(layout.Root, "d"), token, (null, layout.ClusterId), (null, null, null, scenario.Fault.Bind("n4", ManualWorker.Suppress<CatalogLearnerSyncService>)));
        ServerApplication[] restarted = [a, b, c, d];
        await VerifyRecoveredSnapshotAsync(restarted, compacted, token);
        await TestMajoritiesAsync(restarted, scenario, token, ceiling);
        foreach (var host in restarted)
            _ = await Assert.That(host.Services.Require<IGroupLeaderTable>().HasLocalAuthority(group, out _)).IsFalse();

        scenario.Fault.RestoreDataVoters();

        using var restored = CreateBinaryChannel(nodes[0].Uri);
        var client = new CacheWireClient(restored);
        await (Client: client, Request: read, Hosts: restarted, Group: group).WaitUntilValueAsync(
            static async (state, stopping) =>
            {
                if (!HasDataLeader(state.Hosts, state.Group))
                    return false;

                try
                {
                    var value = await state.Client.GetValueAsync(state.Request, cancellationToken: stopping);
                    _ = await Assert.That((value.Found, value.Value?.StringValue)).IsEqualTo((true, "catalog-ready"));
                    return true;
                }
                catch (ServerCallException error) when (IsNoLeader(error) || (error.StatusCode == FrameStatus.Unavailable &&
                    string.Equals(error.Message, "cluster_route_unavailable", StringComparison.Ordinal)))
                {
                    return false;
                }
            },
            token);
    }

    private static bool HasDataLeader(ServerApplication[] hosts, string group)
    {
        if (!hosts[0].Services.Require<IGroupLeaderTable>().TryGetLeader(group, out var route))
            return false;

        foreach (var host in hosts)
        {
            if (string.Equals(host.Services.Require<CatalogHostState>().LocalNodeId, route.NodeId, StringComparison.Ordinal))
                return host.Services.Require<IGroupLeaderTable>().HasLocalAuthority(group, out var term) && term == route.Term;
        }

        return false;
    }

    private static async Task TestMajoritiesAsync(
        ServerApplication[] hosts,
        (ReplicaNetworkFaults Fault, Guid Operation, ReplicaVotingRecord Joint) scenario,
        CancellationToken token,
        ulong? beforeRestart = null)
    {
        var logs = new IFollowerLog[hosts.Length];
        for (var index = 0; index < hosts.Length; index++)
            logs[index] = await WaitForJointAsync(hosts[index], token);

        var joint = scenario.Joint;
        _ = await Assert.That((joint.IsJoint, joint.CanVote("n3"), joint.CanVoteInNewConfiguration("n3"), joint.CanVoteInNewConfiguration("n4")))
                        .IsEqualTo((true, true, false, true));
        var ceiling = beforeRestart ?? await IsolateJointAsync(hosts, scenario.Fault, joint, token);
        var observed = await ReadJointCommitAsync(hosts, joint, token);
        _ = await Assert.That(observed).IsLessThanOrEqualTo(ceiling);
        var old = scenario.Fault.Connect("n1", "n3");
        await VerifyIsolatedPairAsync((hosts[0], hosts[2]), (logs[0], logs[2]), (old, ceiling), token);
        var next = scenario.Fault.Connect("n1", "n4");
        await VerifyIsolatedPairAsync((hosts[0], hosts[3]), (logs[0], logs[3]), (next, ceiling), token);

        _ = scenario.Fault.Connect("n1", "n2");
        await VotingProgress.AdvanceAsync([hosts[0], hosts[1]], false, token);
        var shared = hosts[0].Services.Require<CatalogHostState>();
        await (Catalog: shared, scenario.Operation).WaitUntilAsync(
            static state => state.Catalog.Current?.MetadataLearners is { IsEmpty: false } changes && changes[^1].Promotion?.OperationId == state.Operation,
            TimeSpan.FromSeconds(45),
            TimeProvider.System,
            token);
        _ = await Assert.That(shared.Current!.MetadataVoting!.Voters.AsSpan().SequenceEqual(["n1", "n2", "n4"])).IsTrue();
    }

    private static async Task VerifyIsolatedPairAsync(
        (ServerApplication First, ServerApplication Second) hosts,
        (IFollowerLog First, IFollowerLog Second) logs,
        (ReplicaNetworkFaults.Link Link, ulong Index) expected,
        CancellationToken token)
    {
        await expected.Link.Ballots.Task.WaitAsync(TimeSpan.FromSeconds(20), TimeProvider.System, token);
        var first = hosts.First.Services.Require<ReplicaGroupCommitters>();
        var second = hosts.Second.Services.Require<ReplicaGroupCommitters>();
        await (first, second).WaitUntilAsync(
            static pair => pair.first.FindAuthorized(CatalogLogCommand.GroupId) == null && pair.second.FindAuthorized(CatalogLogCommand.GroupId) == null,
            TimeSpan.FromSeconds(12),
            TimeProvider.System,
            token);
        _ = await Assert.That((await logs.First.GetStatusAsync(token)).EffectiveCommitIndex).IsLessThanOrEqualTo(expected.Index);
        _ = await Assert.That((await logs.Second.GetStatusAsync(token)).EffectiveCommitIndex).IsLessThanOrEqualTo(expected.Index);
    }

    private static async Task VerifyRecoveredSnapshotAsync(ServerApplication[] hosts, (string NodeId, ulong SnapshotIndex) expected, CancellationToken token)
    {
        var owner = Array.Find(hosts, host => string.Equals(host.Services.Require<CatalogHostState>().LocalNodeId, expected.NodeId, StringComparison.Ordinal));
        var log = await WaitForJointAsync(ThrowHelper.Required(owner, "The compacted voter did not restart."), token);
        _ = await Assert.That((await log.GetRetentionAsync(token)).SnapshotIndex).IsEqualTo(expected.SnapshotIndex);
    }

    private static async Task<IFollowerLog> WaitForJointAsync(ServerApplication host, CancellationToken token)
    {
        var registry = host.Services.Require<ReplicaGroupRegistry>();
        await registry.WaitUntilValueAsync(
            static async (current, stopping) => current.TryGetLog(CatalogLogCommand.GroupId, out var log) &&
                                                await log.GetStatusAsync(stopping) is { VotingConfiguration: { IsJoint: true } voting } status &&
                                                status.CommitIndex >= voting.Index,
            TimeSpan.FromSeconds(50),
            token);
        return registry.TryGetLog(CatalogLogCommand.GroupId, out var found)
            ? found
            : ThrowHelper.Throw<IFollowerLog>(new InvalidOperationException("The metadata WAL disappeared before partitioning."));
    }

    private static class VotingProgress
    {
        internal static Task AdvanceAsync(ServerApplication[] hosts, bool joint, CancellationToken token) => (Hosts: hosts, Joint: joint).WaitUntilValueAsync(
            static async (state, stopping) =>
            {
                foreach (var host in state.Hosts)
                {
                    if (await ProgressAsync(host, state.Joint, stopping))
                        return true;
                }

                return false;
            },
            TimeSpan.FromSeconds(60),
            token);

        internal static async Task<(string NodeId, ulong SnapshotIndex)> CompactAsync(ServerApplication[] hosts, ulong joint, CancellationToken token)
        {
            (string NodeId, ulong SnapshotIndex) result = default;
            await (Hosts: hosts, Joint: joint).WaitUntilValueAsync(
                async (state, stopping) =>
                {
                    foreach (var host in state.Hosts)
                    {
                        var group = host.Services.Require<ReplicaGroupCommitters>().FindAuthorized(CatalogLogCommand.GroupId);
                        if (group == null || !group.Registry.TryGetLog(CatalogLogCommand.GroupId, out var log))
                            continue;

                        var status = await log.GetStatusAsync(stopping);
                        if (status.CommitIndex < state.Joint || status.VotingConfiguration is not { IsJoint: true })
                            continue;

                        var journal = host.Services.Require<IJournalCoordinator>();
                        _ = await group.CompactOwnedLogAsync(new ReplicaLogCompactionPolicy(1, 1, 1), journal, stopping);
                        var snapshot = (await log.GetRetentionAsync(stopping)).SnapshotIndex;
                        if (snapshot < state.Joint)
                            continue;

                        result = (host.Services.Require<CatalogHostState>().LocalNodeId, snapshot);
                        return true;
                    }

                    return false;
                },
                TimeSpan.FromSeconds(30),
                token);
            return result;
        }

        private static async Task<bool> ProgressAsync(ServerApplication host, bool joint, CancellationToken token)
        {
            var committers = host.Services.Require<ReplicaGroupCommitters>();
            var catalog = host.Services.Require<CatalogHostState>().Current;
            if (catalog == null || CatalogMetadataLearners.Pending(catalog.MetadataLearners) is not { } assignment ||
                committers.FindAuthorized(CatalogLogCommand.GroupId) is not { Tenure: { Authorized: true } leader } committer ||
                !committer.Registry.TryGetLog(CatalogLogCommand.GroupId, out var log))
                return false;

            var before = await log.GetStatusAsync(token);
            if (joint && before.VotingConfiguration is { IsJoint: true })
                return true;

            if (!joint && before.VotingConfiguration is { IsJoint: false } stable && stable.CanVote("n4"))
                return true;

            var transfers = host.Services.Require<ReplicaStateTransfers>();
            await transfers.SyncLearnerAsync(committer, assignment, leader.Term, token);
            var after = await log.GetStatusAsync(token);
            return joint ? after.VotingConfiguration is { IsJoint: true } : after.VotingConfiguration is { IsJoint: false } final && final.CanVote("n4");
        }
    }
}
