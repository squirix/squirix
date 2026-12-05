using System;
using System.Collections.Generic;
using System.IO;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Adapters.Wire.Replication;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Composition;
using Squirix.Server.IntegrationTests.Support;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Mtls;
using Squirix.Server.TestKit.Networking;
using Squirix.Server.Utils;
using Squirix.Transport.Binary;
using Squirix.Transport.Wire.Cache;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.IntegrationTests.Cluster.Replication.CatalogElectionHostingTests;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>Exercises separate old and new majorities while real metadata WALs hold the same joint configuration.</summary>
public sealed class CatalogMetadataJointHostingTests : NodeIntegrationTestBase
{
    /// <summary>Neither half majority can re-elect or commit, while the two common voters can finish the transition.</summary>
    /// <param name="restart">Whether all hosts restart from their durable volumes during joint voting.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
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
        var manifest = new GenesisManifest(1, Guid.NewGuid(), [Voter(peers[0], 1), Voter(peers[1], 2), Voter(peers[2], 3)]);
        var candidate = Voter(peers[3], 4);
        var path = Path.Join(root, "genesis.json");
        var operation = new SquirixServerMetadataReplacementOptions { OperationId = Guid.NewGuid(), CandidateNodeId = "n4", ReplacedNodeId = "n3" };
        var faults = new Network();
        var join = new SquirixServerJoinOptions
        {
            PeerAddress = candidate.PeerAddress,
            NativeAddress = candidate.NativeAddress,
            RespAddress = candidate.RespAddress,
            Seeds = [new SquirixServerPeerOptions { NodeId = peers[0].NodeId, Uri = peers[0].InterNodeUri! }],
        };

        try
        {
            await File.WriteAllBytesAsync(path, JsonSerializer.SerializeToUtf8Bytes(manifest, CatalogGenesisJsonContext.Default.GenesisManifest), token);
            await using var a = await StartVoterAsync(owned, (nodes[0], peers), path, Path.Join(root, "a"), token, configuration: (null, operation, null, faults.Bind("n1")));
            await using var b = await StartVoterAsync(owned, (nodes[1], peers), path, Path.Join(root, "b"), token, configuration: (null, operation, null, faults.Bind("n2")));
            await using var c = await StartVoterAsync(owned, (nodes[2], peers), path, Path.Join(root, "c"), token, configuration: (null, operation, null, faults.Bind("n3")));
            await a.Services.Require<CatalogHostState>().WaitUntilAsync(static view => view.Current?.Slots != null, token);
            await using var d = await StartVoterAsync(owned, (nodes[3], peers), null, Path.Join(root, "d"), token, (join, manifest.ClusterId), (null, operation, null, faults.Bind("n4")));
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
            foreach (var node in nodes)
                ListenPortPool.IntegrationTests.ReleasePort(node.Uri.Port);
            foreach (var member in manifest.Voters)
                ListenPortPool.IntegrationTests.ReleasePort(member.RespAddress.Port);
            ListenPortPool.IntegrationTests.ReleasePort(candidate.RespAddress.Port);
        }
    }

    private static async Task RestartJointAsync(
        ClusterIdentity identity,
        (ClusterNode[] Nodes, ServerPeer[] Peers) members,
        ServerApplication[] hosts,
        (string Root, Guid ClusterId) layout,
        (Network Fault, Guid Operation, ReplicaVotingRecord Joint) scenario,
        CancellationToken token)
    {
        foreach (var host in hosts)
        {
            var log = await WaitForJointAsync(host, token);
            _ = await Assert.That(ReplicaVotingRecord.Matches(scenario.Joint, (await log.GetStatusAsync(token)).VotingConfiguration)).IsTrue();
        }

        var compacted = await VotingProgress.CompactAsync(hosts, scenario.Joint.Index, token);
        using (var channel = CreateBinaryChannel(members.Nodes[0].Uri))
            await VerifyWriteAsync(new CacheWireClient(channel), "persisted-during-joint", token);

        var ceiling = await ReadJointCommitAsync(hosts, scenario.Joint, token);
        _ = scenario.Fault.Connect("n1", "n3");
        var stopping = new Task[hosts.Length];
        for (var index = 0; index < hosts.Length; index++)
            stopping[index] = hosts[index].DisposeAsync().AsTask();
        await Task.WhenAll(stopping);
        var (nodes, peers) = members;
        await using var a = await StartVoterAsync(identity, (nodes[0], peers), null, Path.Join(layout.Root, "a"), token, configuration: (null, null, null, scenario.Fault.Bind("n1")));
        await using var b = await StartVoterAsync(identity, (nodes[1], peers), null, Path.Join(layout.Root, "b"), token, configuration: (null, null, null, scenario.Fault.Bind("n2")));
        await using var c = await StartVoterAsync(identity, (nodes[2], peers), null, Path.Join(layout.Root, "c"), token, configuration: (null, null, null, scenario.Fault.Bind("n3")));
        await using var d = await StartVoterAsync(identity, (nodes[3], peers), null, Path.Join(layout.Root, "d"), token, (null, layout.ClusterId), (null, null, null, scenario.Fault.Bind("n4")));
        ServerApplication[] restarted = [a, b, c, d];
        await VerifyRecoveredSnapshotAsync(restarted, compacted, token);
        await TestMajoritiesAsync(restarted, scenario, token, ceiling);
        using var restored = CreateBinaryChannel(nodes[0].Uri);
        var read = new GetValueAsyncRequest { CacheName = "default", Key = "persisted-during-joint" };
        var client = new CacheWireClient(restored);
        await (Client: client, Request: read).WaitUntilValueAsync(
            static async (state, stopping) =>
            {
                try
                {
                    var value = await state.Client.GetValueAsync(state.Request, cancellationToken: stopping);
                    _ = await Assert.That((value.Found, value.Value?.StringValue)).IsEqualTo((true, "catalog-ready"));
                    return true;
                }
                catch (ServerCallException error) when (error.StatusCode == FrameStatus.Unavailable &&
                    string.Equals(error.Message, "cluster_route_unavailable", StringComparison.Ordinal))
                {
                    return false;
                }
            },
            token);
    }

    private static async Task VerifyRecoveredSnapshotAsync(
        ServerApplication[] hosts, (string NodeId, ulong SnapshotIndex) expected, CancellationToken token)
    {
        var owner = Array.Find(hosts, host => string.Equals(host.Services.Require<CatalogHostState>().LocalNodeId, expected.NodeId, StringComparison.Ordinal));
        var log = await WaitForJointAsync(ThrowHelper.Required(owner, "The compacted voter did not restart."), token);
        _ = await Assert.That((await log.GetRetentionAsync(token)).SnapshotIndex).IsEqualTo(expected.SnapshotIndex);
    }

    private static async Task<ulong> ReadJointCommitAsync(ServerApplication[] hosts, ReplicaVotingRecord joint, CancellationToken token)
    {
        var commit = joint.Index;
        foreach (var host in hosts)
        {
            var log = await WaitForJointAsync(host, token);
            var status = await log.GetStatusAsync(token);
            _ = await Assert.That(ReplicaVotingRecord.Matches(joint, status.VotingConfiguration)).IsTrue();
            commit = Math.Max(commit, status.CommitIndex);
        }

        return commit;
    }

    private static async Task TestMajoritiesAsync(
        ServerApplication[] hosts,
        (Network Fault, Guid Operation, ReplicaVotingRecord Joint) scenario,
        CancellationToken token,
        ulong? beforeRestart = null)
    {
        var logs = new IFollowerLog[hosts.Length];
        for (var index = 0; index < hosts.Length; index++)
            logs[index] = await WaitForJointAsync(hosts[index], token);

        var joint = scenario.Joint;
        _ = await Assert.That((joint.IsJoint, joint.CanVote("n3"), joint.CanVoteInNewConfiguration("n3"), joint.CanVoteInNewConfiguration("n4")))
            .IsEqualTo((true, true, false, true));
        var observed = await ReadJointCommitAsync(hosts, joint, token);
        var ceiling = beforeRestart ?? observed;
        _ = await Assert.That(observed).IsLessThanOrEqualTo(ceiling);
        var old = scenario.Fault.Connect("n1", "n3");
        await VerifyIsolatedPairAsync((hosts[0], hosts[2]), (logs[0], logs[2]), (old, ceiling), token);
        var next = scenario.Fault.Connect("n1", "n4");
        await VerifyIsolatedPairAsync((hosts[0], hosts[3]), (logs[0], logs[3]), (next, ceiling), token);

        _ = scenario.Fault.Connect("n1", "n2");
        await VotingProgress.AdvanceAsync([hosts[0], hosts[1]], false, token);
        var shared = hosts[0].Services.Require<CatalogHostState>();
        await (Catalog: shared, scenario.Operation).WaitUntilAsync(
            static state => state.Catalog.Current?.MetadataLearners is { IsEmpty: false } changes &&
                            changes[^1].Promotion?.OperationId == state.Operation,
            TimeSpan.FromSeconds(45),
            TimeProvider.System,
            token);
        _ = await Assert.That(shared.Current!.MetadataVoting!.Voters.AsSpan().SequenceEqual(["n1", "n2", "n4"])).IsTrue();
    }

    private static async Task<IFollowerLog> WaitForJointAsync(ServerApplication host, CancellationToken token)
    {
        var registry = host.Services.Require<ReplicaGroupRegistry>();
        await registry.WaitUntilValueAsync(
            static async (current, stopping) => current.TryGetLog(CatalogLogCommand.GroupId, out var log) &&
                (await log.GetStatusAsync(stopping)).VotingConfiguration is { IsJoint: true },
            TimeSpan.FromSeconds(50),
            token);
        return registry.TryGetLog(CatalogLogCommand.GroupId, out var found)
            ? found
            : ThrowHelper.Throw<IFollowerLog>(new InvalidOperationException("The metadata WAL disappeared before partitioning."));
    }

    private static async Task VerifyIsolatedPairAsync(
        (ServerApplication First, ServerApplication Second) hosts,
        (IFollowerLog First, IFollowerLog Second) logs,
        (Network.Link Link, ulong Index) expected,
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
        _ = await Assert.That((await logs.First.GetStatusAsync(token)).CommitIndex).IsLessThanOrEqualTo(expected.Index);
        _ = await Assert.That((await logs.Second.GetStatusAsync(token)).CommitIndex).IsLessThanOrEqualTo(expected.Index);
    }

    private static class VotingProgress
    {
        internal static void SuppressAutomaticSync(TestServiceCollection services)
        {
            for (var index = 0; index < services.Count; index++)
            {
                var registration = services[index];
                if (registration.ServiceType == typeof(INodeService) && registration.ImplementationFactory is { } original)
                    services[index] = registration with { ImplementationFactory = new ScheduledFactory(original).Create };
            }
        }

        internal static Task AdvanceAsync(ServerApplication[] hosts, bool joint, CancellationToken token) =>
            (Hosts: hosts, Joint: joint).WaitUntilValueAsync(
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

        private sealed record ScheduledFactory(Func<IServiceProvider, object?> Original)
        {
            internal object? Create(IServiceProvider provider)
            {
                var service = Original(provider);
                if (service is not CatalogLearnerSyncService worker)
                    return service;

                worker.Dispose();
                return InactiveService.Instance;
            }
        }

        private sealed class InactiveService : INodeService
        {
            internal static readonly InactiveService Instance = new();

            public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

            public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
        }
    }

    private sealed class Network
    {
        private Link? _link;

        internal Action<TestServiceCollection> Bind(string from) => services =>
        {
            _ = services.AddSingleton(sp => new Gateway(sp.Require<ReplicaRpcGateway>(), from, this));
            _ = services.RemoveAll<IReplicaRpcGateway>().AddSingleton<IReplicaRpcGateway>(static sp => sp.Require<Gateway>());
            _ = services.RemoveAll<IReplicaVoteGateway>().AddSingleton<IReplicaVoteGateway>(static sp => sp.Require<Gateway>());
            VotingProgress.SuppressAutomaticSync(services);
        };

        internal Link Connect(string left, string right)
        {
            var current = new Link(left, right);
            Volatile.Write(ref _link, current);
            return current;
        }

        internal void ObservePreVote(string from, string to, in ReplicaRpcHeader header)
        {
            var current = Volatile.Read(ref _link);
            if (string.Equals(header.GroupId, CatalogLogCommand.GroupId, StringComparison.Ordinal) && current?.Includes(from) == true)
                current.Observe(from, to);
        }

        internal Link? Reach(string from, string to, in ReplicaRpcHeader header)
        {
            if (!string.Equals(header.GroupId, CatalogLogCommand.GroupId, StringComparison.Ordinal))
                return null;

            var current = Volatile.Read(ref _link);
            return current?.Contains(from, to) == false
                ? throw new IOException("The scheduled metadata link is partitioned.")
                : current;
        }

        internal sealed record Link(string Left, string Right)
        {
            private readonly HashSet<(string From, string To)> _attempts = [];
            private readonly Lock _gate = new();

            internal TaskCompletionSource Ballots { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

            internal bool Includes(string node) => string.Equals(Left, node, StringComparison.Ordinal) || string.Equals(Right, node, StringComparison.Ordinal);

            internal void Observe(string from, string to)
            {
                lock (_gate)
                {
                    if (!_attempts.Add((from, to)))
                        _ = Ballots.TrySetResult();
                }
            }

            internal bool Contains(string from, string to) =>
                (string.Equals(Left, from, StringComparison.Ordinal) && string.Equals(Right, to, StringComparison.Ordinal)) ||
                (string.Equals(Left, to, StringComparison.Ordinal) && string.Equals(Right, from, StringComparison.Ordinal));
        }
    }

    private sealed class Gateway : IReplicaRpcGateway, IReplicaVoteGateway
    {
        private readonly ReplicaRpcGateway _inner;
        private readonly string _from;
        private readonly Network _limits;

        internal Gateway(ReplicaRpcGateway inner, string from, Network limits)
        {
            _inner = inner;
            _from = from;
            _limits = limits;
        }

        public async Task<FollowerLogAppendResult> AppendEntriesAsync(string nodeId, ReplicaRpcHeader header, FollowerBatch batch, CancellationToken cancellationToken)
        {
            _ = _limits.Reach(_from, nodeId, in header);
            var reply = await _inner.AppendEntriesAsync(nodeId, header, batch, cancellationToken);
            _ = _limits.Reach(_from, nodeId, in header);
            return reply;
        }

        public async Task<FollowerLogVoteResult> PreVoteAsync(string nodeId, ReplicaRpcHeader header, ulong lastLogIndex, ulong lastLogTerm, CancellationToken cancellationToken)
        {
            _limits.ObservePreVote(_from, nodeId, in header);
            _ = _limits.Reach(_from, nodeId, in header);
            var reply = await _inner.PreVoteAsync(nodeId, header, lastLogIndex, lastLogTerm, cancellationToken);
            _ = _limits.Reach(_from, nodeId, in header);
            return reply;
        }

        public async Task<FollowerLogVoteResult> RequestVoteAsync(string nodeId, ReplicaRpcHeader header, ulong lastLogIndex, ulong lastLogTerm, CancellationToken cancellationToken)
        {
            _ = _limits.Reach(_from, nodeId, in header);
            var reply = await _inner.RequestVoteAsync(nodeId, header, lastLogIndex, lastLogTerm, cancellationToken);
            _ = _limits.Reach(_from, nodeId, in header);
            return reply;
        }
    }
}
