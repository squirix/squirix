using System;
using System.Collections.Generic;
using System.IO;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Clustering;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Composition;
using Squirix.Server.Networking.Scurry;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Replication;
using Squirix.Server.Node.Services;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Mtls;
using Squirix.Server.TestKit.Networking;
using Squirix.Testing.ServerHosting.Cluster.Replication;
using Squirix.Testing.ServerHosting.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Testing.ServerHosting.Support.CatalogTestHost;

namespace Squirix.ChaosTests.Cluster.Replication;

/// <summary>Exercises the removal lifecycle using actual joint configurations and the original volumes.</summary>
public sealed partial class CatalogRemovalMatrixTests : NodeIntegrationTestBase
{
    private static readonly TimeSpan Progress = TimeSpan.FromSeconds(40);

    /// <summary>Both voter sets must approve each transition before the old disk is permanently fenced.</summary>
    /// <param name="replicas">The configured replication factor.</param>
    /// <param name="partition">When true, isolate each voter set during joint consensus and start a fresh retry window before restart.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    [Arguments(3, false)]
    [Arguments(5, false)]
    [Arguments(3, true)]
    [Arguments(5, true)]
    [Timeout(125_000)]
    public async Task RemovalSurvivesPartitionsAndRestart(int replicas, bool partition, CancellationToken token)
    {
        var nodes = CreateNodes(replicas);
        ClusterIdentity? identity = null;
        var peers = ClusterIdentity.CreatePeers(nodes, ref identity);
        using var owned = identity!;
        using var root = new TempDirectory("remove");
        var ids = CreateVoters(peers);
        var manifest = RangeHostingManifest.Create(Guid.NewGuid(), [.. ids.AsSpan(0, 3)], 2, [.. ids.AsSpan(3, replicas - 3)]);
        var path = Path.Join(root, "genesis.json");
        var network = new ReplicaNetworkFaults();
        var hosts = new List<ServerApplication>();
        try
        {
            await File.WriteAllBytesAsync(path, JsonSerializer.SerializeToUtf8Bytes(manifest, CatalogGenesisJsonContext.Default.GenesisManifest), token);
            for (var i = 0; i < replicas; i++)
                await StartAsync(i);

            var observer = Catalog(hosts[0]);
            await observer.WaitUntilAsync(static view => view.Serving?.Ranges?.Routes.Length == 2, Progress, TimeProvider.System, token);
            var request = new CatalogRemovalRequest(manifest.ClusterId, Guid.NewGuid(), ids[2].NodeId, ids[2].Incarnation);
            await CheckPreflightAsync(hosts, request, network, token);
            await StartAsync(replicas);
            var run = new RemovalRun(hosts, network, request, ids);
            await run.EvacuateAsync(partition, token);
            await StopAsync(hosts);
            for (var i = 0; i <= replicas; i++)
            {
                if (i != 2)
                    await StartAsync(i);
            }

            await run.CheckRestartAsync(token);
            await StartAsync(2);
            await run.VerifyOldDiskAsync(hosts[^1], token);
            await StartAsync(replicas + 1);
            await run.VerifyFreshJoinAsync(hosts[^1], token);
            await run.LoseLeaderAsync(token);
        }
        finally
        {
            await StopAsync(hosts);
            CatalogListenPorts.Return(ListenPortPool.IntegrationTests, nodes, ids);
        }

        return;

        async Task StartAsync(int index)
        {
            var node = nodes[index];
            var join = index < replicas ? null : Join(ids[index], peers);
            var app = await VoterHost.StartDataVoterAsync(
                owned,
                (node, peers, replicas),
                join == null ? path : null,
                Path.Join(root, node.NodeId),
                token,
                join == null ? null : (join, manifest.ClusterId),
                (null, null, null, network.Bind(node.NodeId, ManualWorker.Suppress<CatalogLearnerSyncService>), null));
            hosts.Add(app);
        }
    }

    private static CatalogHostState Catalog(ServerApplication app) => app.Services.Require<CatalogHostState>();

    private static CatalogNodeIdentity[] CreateVoters(ReadOnlySpan<ServerPeer> peers)
    {
        var ids = new CatalogNodeIdentity[peers.Length];
        for (var i = 0; i < ids.Length; i++)
            ids[i] = Voter(peers[i], i + 1);
        return ids;
    }

    private static ClusterNode[] CreateNodes(int replicas)
    {
        var nodes = new ClusterNode[replicas + 2];
        for (var i = 0; i < nodes.Length; i++)
            nodes[i] = new ClusterNode($"n{i + 1}", GetNextHttpUri());

        return nodes;
    }

    private static async Task CheckPreflightAsync(List<ServerApplication> hosts, CatalogRemovalRequest request, ReplicaNetworkFaults network, CancellationToken token)
    {
        var leader = await LeaderAsync(hosts, CatalogLogCommand.GroupId, token);
        var worker = PlacementWorker(leader);
        var refusal = await worker.BeginRemovalAsync(request, token);
        _ = await Assert.That(refusal.Reason).IsEqualTo("InsufficientDataCapacity");
        network.Isolate();
        await hosts.WaitUntilAsync(static all => all.TrueForAll(static host => Authorized(host, CatalogLogCommand.GroupId) == null), Progress, TimeProvider.System, token);
        try
        {
            _ = await worker.BeginRemovalAsync(request, token);
            throw new InvalidDataException("A minority accepted a removal request.");
        }
        catch (InvalidOperationException error) when (error.Message.Contains("current catalog leader", StringComparison.Ordinal))
        {
            _ = await Assert.That(Catalog(leader).Current!.Ranges!.Metadata.Removal).IsNull();
        }
        finally
        {
            network.Heal();
        }

        _ = await LeaderAsync(hosts, CatalogLogCommand.GroupId, token);
    }

    private static ReplicaGroupCommitter? Authorized(ServerApplication host, string group) => host.Services.Require<ReplicaGroupCommitters>().FindAuthorized(group);

    private static JoinOptions Join(CatalogNodeIdentity node, ServerPeer[] peers) => new()
    {
        PeerAddress = node.PeerAddress,
        NativeAddress = node.NativeAddress,
        RespAddress = node.RespAddress,
        Seeds = [JoinSeed(peers[0]), JoinSeed(peers[1])],
    };

    private static async Task<ServerApplication> LeaderAsync(List<ServerApplication> hosts, string group, CancellationToken token)
    {
        ServerApplication? leader = null;
        await hosts.WaitUntilAsync(
            all =>
            {
                leader = all.Find(host => Authorized(host, group) != null && Catalog(host).Serving != null);
                return leader != null;
            },
            Progress,
            TimeProvider.System,
            token);
        return leader!;
    }

    private static async Task StopAsync(List<ServerApplication> hosts)
    {
        await Task.WhenAll(hosts.ConvertAll(static app => app.DisposeAsync().AsTask()));
        hosts.Clear();
    }

    private sealed partial class RemovalRun
    {
        private readonly Dictionary<string, ClusterDirectHint> _hints = new(2, StringComparer.Ordinal);
        private readonly List<ServerApplication> _hosts;
        private readonly CatalogNodeIdentity[] _ids;
        private readonly ReplicaNetworkFaults _network;
        private readonly CatalogRemovalRequest _request;
        private readonly Dictionary<string, TryAddEntryAsyncRequest> _writes = new(2, StringComparer.Ordinal);
        private readonly Dictionary<string, string> _originalKeys = new(2, StringComparer.Ordinal);
        private ulong _completed;

        internal RemovalRun(List<ServerApplication> hosts, ReplicaNetworkFaults network, CatalogRemovalRequest request, CatalogNodeIdentity[] ids)
        {
            _hosts = hosts;
            _network = network;
            _request = request;
            _ids = ids;
        }

        private CatalogHostState Observer => Catalog(_hosts[0]);

        internal async Task EvacuateAsync(bool partition, CancellationToken token)
        {
            var leader = await LeaderAsync(_hosts, CatalogLogCommand.GroupId, token);
            await EnrollHostAsync((leader, leader == _hosts[0] ? _hosts[1] : _hosts[0]), _ids[^2].NodeId, token);
            await WriteReceiptsAsync("receipt", token);
            var worker = PlacementWorker(leader);
            var start = await worker.BeginRemovalAsync(_request, token);
            _ = await Assert.That((start.Stage, start.RemainingGroups)).IsEqualTo(("Data", 3));
            await Observer.WaitUntilAsync(static view => view.Current?.Ranges?.Metadata.Removal != null, Progress, TimeProvider.System, token);
            var removal = Observer.Current!.Ranges!.Metadata.Removal!;
            TestContext.GetRequiredCurrent().Output.WriteLine($"operation={_request.OperationId} incarnation={_request.Incarnation} revision={removal.Revision}");
            foreach (var step in removal.Steps)
            {
                var group = step.GroupId == _request.ClusterId ? CatalogLogCommand.GroupId : step.GroupId.ToString("N");
                await ChangeVotersAsync(group, step, partition, token);
            }

            await Observer.WaitUntilAsync(static view => view.Current?.Membership?.Retirements.Length == 1, Progress, TimeProvider.System, token);
            _completed = Observer.Current.Membership!.Retirements[0].Revision;
            if (partition)
            {
                // Six election rounds can outlive the retry window. Retain the original values and
                // start a fresh replay window for restart and failover in this schedule.
                foreach (var (group, receipt) in _writes)
                    _originalKeys.Add(group, receipt.Key);

                _writes.Clear();
                await WriteReceiptsAsync("restart", token);
            }

            await VerifyReceiptsAsync(token);
        }

        internal async Task CheckRestartAsync(CancellationToken token)
        {
            var leader = await LeaderAsync(_hosts, CatalogLogCommand.GroupId, token);
            var result = await PlacementWorker(leader).BeginRemovalAsync(_request, token);
            _ = await Assert.That((result.Stage, result.Revision, result.RemainingGroups)).IsEqualTo(("Removed", _completed, 0));
            foreach (var host in _hosts)
                await VerifyViewAsync(host, token);

            await VerifyReceiptsAsync(token);
        }

        internal async Task VerifyOldDiskAsync(ServerApplication old, CancellationToken token)
        {
            await Catalog(old).WaitUntilAsync(static state => state.LocalAdmission == CatalogJoinStatus.Rejected, Progress, TimeProvider.System, token);
            _ = await Assert.That(Catalog(old).Serving).IsNull();
            _ = await Assert.That(Observer.AuthorizesPeer(_request.NodeId)).IsFalse();
            foreach (var (group, receipt) in _writes)
            {
                _ = await Assert.That(Authorized(old, group)).IsNull();
                await DynamicMinorityNativeProbe.VerifyAsync(_ids[2].NativeAddress, _hints[group], "default", _originalKeys.GetValueOrDefault(group, receipt.Key), token);
                _ = await DynamicMinorityNativeProbe.VerifyIsolatedAsync(_ids[2].NativeAddress, null, "default", receipt.Key, token);
            }
        }

        internal async Task VerifyFreshJoinAsync(ServerApplication fresh, CancellationToken token)
        {
            var id = _ids[^1].NodeId;
            await Observer.WaitUntilAsync(view => view.Current?.Membership?.Contains(id) == true, Progress, TimeProvider.System, token);
            var members = Observer.Current!.Membership!;
            var count = 0;
            foreach (var entry in members.Admissions)
            {
                if (string.Equals(entry.Node.NodeId, id, StringComparison.Ordinal))
                    count++;
            }

            _ = await Assert.That(count).IsEqualTo(1);
            _ = await Assert.That(members.IsRetired(_request.NodeId)).IsTrue();
            await Catalog(fresh).WaitUntilAsync(static view => view.Serving != null, Progress, TimeProvider.System, token);
            _ = await Assert.That(Catalog(fresh).AuthorizesPeer(_request.NodeId)).IsFalse();
        }

        internal async Task LoseLeaderAsync(CancellationToken token)
        {
            var group = Observer.Current!.Groups!.Placements[0].StorageId;
            var leader = await LeaderAsync(_hosts, group, token);
            _ = _hosts.Remove(leader);
            await leader.DisposeAsync();
            _ = await LeaderAsync(_hosts, CatalogLogCommand.GroupId, token);
            await VerifyReceiptsAsync(token);
        }

        private Uri Address(ServerApplication host) => Array.Find(_ids, node => string.Equals(node.NodeId, Catalog(host).LocalNodeId, StringComparison.Ordinal))!.NativeAddress;

        private async Task VerifyViewAsync(ServerApplication host, CancellationToken token)
        {
            var pool = host.Services.Require<ServerClientPool>();

            // The pool registers the local endpoint as well as remote peers.
            var expected = new HashSet<string>(_hosts.ConvertAll(static app => Catalog(app).LocalNodeId), StringComparer.Ordinal);
            await Catalog(host).WaitUntilAsync(
                view => view.Serving?.Membership?.IsRetired(_request.NodeId) == true && expected.SetEquals(pool.NodeIds),
                Progress,
                TimeProvider.System,
                token);
            var view = Catalog(host).Serving!;
            var restored = CatalogCheckpointStore.DecodeRange(CatalogCheckpointStore.Pack(view));
            _ = await Assert.That(restored.Membership!.Retirements[0].Revision).IsEqualTo(_completed);
            var reply = CatalogJoinReply.Redirect(Catalog(host).Manifest, view);
            var discovery = await CatalogTopologyDiscovery.ProjectAsync(view, static (_, _) => Task.FromResult<LeaderRoute?>(null), token);
            foreach (var peer in pool.NodeIds)
                _ = await Assert.That(peer).IsNotEqualTo(_request.NodeId);
            foreach (var referral in reply.Referrals)
                _ = await Assert.That(referral.NodeId).IsNotEqualTo(_request.NodeId);
            foreach (var node in discovery!.Nodes)
                _ = await Assert.That(node.NodeId).IsNotEqualTo(_request.NodeId);
        }

        private async Task VerifyReceiptsAsync(CancellationToken token)
        {
            foreach (var (group, receipt) in _writes)
            {
                var leader = await LeaderAsync(_hosts, group, token);
                using var channel = CreateBinaryChannel(Address(leader));
                var client = new CacheWireClient(channel);
                if (_originalKeys.TryGetValue(group, out var original))
                    await VerifyReadAsync(client, original, token);
                await VerifyReadAsync(client, receipt.Key, token);
                _ = await Assert.That((await client.AddEntryIfAbsentAsync(receipt, cancellationToken: token)).Added).IsTrue();
                await VerifyReadAsync(client, receipt.Key, token);
                TestContext.GetRequiredCurrent().Output.WriteLine($"group={group} key={receipt.Key} replay=true value=catalog-ready");
            }
        }

        private async Task WriteReceiptsAsync(string prefix, CancellationToken token)
        {
            foreach (var route in Observer.Current!.Ranges!.Routes)
            {
                var group = route.Owner.ToString("N");
                var write = CreateWrite(KeyInRange(in route, prefix));
                var request = new TryAddEntryAsyncRequest { CacheName = write.CacheName, Key = write.Key, Entry = write.Entry, OperationId = write.OperationId };
                var leader = await LeaderAsync(_hosts, group, token);
                using var channel = CreateBinaryChannel(Address(leader));
                var client = new CacheWireClient(channel);
                _ = await Assert.That((await client.AddEntryIfAbsentAsync(request, cancellationToken: token)).Added).IsTrue();
                if (!_hints.ContainsKey(group))
                {
                    _ = await Assert.That(NativeRangeAuthority.TryResolve(Observer.Current, "default", request.Key, out var owner)).IsTrue();
                    _hints.Add(group, owner.Hint(_request.ClusterId, Authorized(leader, group)!.Tenure!.Term));
                }

                _writes.Add(group, request);
            }
        }
    }
}
