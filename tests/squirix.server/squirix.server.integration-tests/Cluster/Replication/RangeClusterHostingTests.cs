using System;
using System.IO;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Composition;
using Squirix.Server.IntegrationTests.Support;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Replication;
using Squirix.Server.Storage;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Mtls;
using Squirix.Server.TestKit.Networking;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.IntegrationTests.Cluster.Replication.CatalogElectionHostingTests;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>Production RF3 listeners and persistent volumes, with one initial range and no simulated elections.</summary>
[NotInParallel]
public sealed class RangeClusterHostingTests : NodeIntegrationTestBase
{
    [Test]
    public async Task BootstrapJoinAndColdRestartPreserveCrossProtocolValues(CancellationToken token)
    {
        using var limit = new CancellationTokenSource(TimeSpan.FromSeconds(45), TimeProvider.System);
        using var lifetime = CancellationTokenSource.CreateLinkedTokenSource(limit.Token, token);
        var stopping = lifetime.Token;
        ClusterNode[] nodes =
        [
            new("n1", GetNextHttpUri()), new("n2", GetNextHttpUri()), new("n3", GetNextHttpUri()), new("n4", GetNextHttpUri()),
        ];
        ClusterIdentity? identity = null;
        var peers = ClusterIdentity.CreatePeers(nodes, ref identity);
        using var owned = identity!;
        using var volumes = new TempDirectory("ranges-rf3");
        var applicant = Voter(peers[3], 4);
        var voters = new[] { Voter(peers[0], 1), Voter(peers[1], 2), Voter(peers[2], 3) };
        var manifest = RangeHostingManifest.Create(Guid.NewGuid(), [.. voters], initialGroups: 1);
        var path = Path.Join(volumes, "genesis.json");
        try
        {
            await File.WriteAllBytesAsync(path, JsonSerializer.SerializeToUtf8Bytes(manifest, CatalogGenesisJsonContext.Default.GenesisManifest), stopping);
            var admitted = await RunAsync(cold: false);
            File.Delete(path);
            var recovered = await RunAsync(cold: true);
            _ = await Assert.That(recovered).IsEqualTo(admitted);
        }
        finally
        {
            CatalogListenPorts.Return(ListenPortPool.IntegrationTests, nodes, manifest.Voters, applicant);
        }

        async Task<CatalogAdmission> RunAsync(bool cold)
        {
            Task<ServerApplication> StartAsync(int i) => StartVoterAsync(owned, (nodes[i], peers), cold ? null : path,
                Path.Join(volumes, nodes[i].NodeId), stopping, configuration: (voters[i].RespAddress, null, null, null));

            await using var a = await StartAsync(0);
            await using var b = await StartAsync(1);
            await using var c = await StartAsync(2);
            var catalog = a.Services.Require<CatalogHostState>();
            await catalog.WaitUntilAsync(static view => view.Current?.Ranges is { Revision: > 0 }, stopping);
            _ = await Assert.That(a.Services.Require<ReplicaGroupRegistry>().EntryPolicy.RangeCluster).IsEqualTo((Guid?)manifest.ClusterId);
            _ = await Assert.That(catalog.Current!.Ranges!.Routes.Length).IsEqualTo(1);
            if (!cold)
                await VerifyAsync(voters[0].NativeAddress, manifest.ClusterId, write: true, stopping);

            var join = cold ? null : new SquirixServerJoinOptions
            {
                PeerAddress = applicant.PeerAddress,
                NativeAddress = applicant.NativeAddress,
                RespAddress = applicant.RespAddress,
                Seeds = [JoinSeed(peers[0])],
            };
            await using var d = await StartVoterAsync(owned, (nodes[3], peers), null, Path.Join(volumes, applicant.NodeId),
                stopping, (join, manifest.ClusterId), (applicant.RespAddress, null, null, null));
            var mirror = d.Services.Require<CatalogHostState>();
            await (catalog, mirror).WaitUntilAsync(static pair =>
                pair.catalog.Current?.Membership?.FindAdmission("n4") is { } admission &&
                pair.mirror.Current?.Membership?.FindAdmission("n4") == admission &&
                pair.mirror.Current?.Ranges is { Revision: > 0 }, stopping);
            var receipt = catalog.Current!.Membership!.FindAdmission("n4")!;
            _ = await Assert.That(receipt.Node.NativeAddress).IsEqualTo(applicant.NativeAddress);
            _ = await Assert.That(receipt.OperationId).IsNotEqualTo(Guid.Empty);
            _ = await Assert.That(RangeVolume.ReadCluster(Path.Join(volumes, applicant.NodeId))).IsEqualTo(manifest.ClusterId);
            await VerifyAsync(applicant.NativeAddress, manifest.ClusterId, write: false, stopping);
            return receipt;
        }
    }

    [Test]
    public async Task PriorDurableCatalogIsRefusedWithoutModifyingItsVolume(CancellationToken token)
    {
        using var volume = new TempDirectory("prior-catalog");
        var old = new GenesisManifest(1, Guid.NewGuid(), [Member("n1"), Member("n2"), Member("n3")]);
        _ = await new CatalogGenesisStore(volume).AuthorizeAsync("n1", old, token);
        var file = Path.Join(volume, CatalogGenesisStore.GenesisName);
        var before = await File.ReadAllBytesAsync(file, token);
        var options = new SquirixServerOptions { NodeId = "n1", ReplicaCount = 3 };
        _ = await NodeAsyncAssert.ThrowsAsync<InvalidDataException>(
            CatalogHosting.ReadStartupIdentityAsync(options, new PersistenceOptions { DataDir = volume }, token),
            TimeSpan.FromSeconds(3), TimeProvider.System, token);
        _ = await Assert.That(Directory.GetFileSystemEntries(volume).Length).IsEqualTo(1);
        var after = await File.ReadAllBytesAsync(file, token);
        _ = await Assert.That(before.AsSpan().SequenceEqual(after)).IsTrue();

        static CatalogNodeIdentity Member(string id) => new(id, Guid.NewGuid(), new Uri($"https://{id}.example:5100"),
            new Uri($"https://{id}.example:6000"), new Uri($"rediss://{id}.example:7200"));
    }

    private static async Task VerifyAsync(Uri seed, Guid cluster, bool write, CancellationToken token)
    {
        using var discovery = CreateBinaryChannel(seed);
        var client = new CacheWireClient(discovery);
        ClusterTopologyResponse? map = null;
        await client.WaitUntilValueAsync(async (wire, ct) =>
        {
            try
            {
                map = await wire.ReadTopologyAsync(2, ct);
                return map.Groups.Count != 0 && map.Groups[0].LeaderTerm >= 2 && map.Groups[0].LeaderNodeId.Length != 0;
            }
            catch (ServerCallException error) when (error.StatusCode == FrameStatus.Unavailable)
            {
                return false;
            }
        }, token);
        var topology = map!;
        _ = await Assert.That(topology.Version).IsEqualTo(2U);
        _ = await Assert.That(topology.ClusterId).IsEqualTo(cluster.ToString("N"));
        _ = await Assert.That(topology.MapRevision).IsGreaterThan(0UL);
        _ = await Assert.That(topology.Ranges.Count).IsEqualTo(1);
        _ = await Assert.That(topology.Groups.Count).IsEqualTo(1);
        var range = topology.Ranges[0];
        var leader = topology.Groups[0];
        _ = await Assert.That(leader.GroupId).IsEqualTo(range.GroupId);
        _ = await Assert.That(leader.Voters.Count).IsEqualTo(3);
        var node = topology.Nodes.Find(item => item.NodeId == leader.LeaderNodeId)!;
        using var native = CreateBinaryChannel(new Uri(node.NativeAddress));
        await using var redis = await RespSocketProbe.ConnectAsync(new Uri(node.RespAddress), token);
        if (write)
        {
            var mutation = CreateWrite("from-native");
            mutation.CacheName = "resp";
            mutation.Entry = new CacheEntryWire { Value = new CacheValue { BinaryValue = "native-value"u8.ToArray() } };
            _ = await native.ExchangeAsync(BinaryOperation.ClusterCall, new ClusterDirectCall
            {
                Hint = Hint(mutation.Key), Operation = BinaryOperation.SetEntry, PayloadMessage = mutation,
            }, SetAsyncResponse.Parser, null, token);
            _ = await Assert.That(await redis.SendAsync(token, "SET", "from-resp", "resp-value")).IsEqualTo("+OK");
        }

        _ = await Assert.That(await redis.SendAsync(token, "GET", "from-native")).IsEqualTo("native-value");
        var response = await native.ExchangeAsync(BinaryOperation.ClusterCall, new ClusterDirectCall
        {
            Hint = Hint("from-resp"), Operation = BinaryOperation.GetValue,
            PayloadMessage = new GetValueAsyncRequest { CacheName = "resp", Key = "from-resp" },
        }, GetValueAsyncResponse.Parser, null, token);
        _ = await Assert.That(response.Found).IsTrue();
        _ = await Assert.That(Encoding.UTF8.GetString(response.Value!.BinaryValue.Span)).IsEqualTo("resp-value");

        ClusterDirectHint Hint(string key) => new(leader.GroupId, range.Epoch, leader.LeaderTerm)
        {
            Range = new(cluster, Guid.ParseExact(range.RangeId, "N"), leader.Configuration, Guid.Empty, RangePartitioner.Hash(key)),
        };
    }
}
