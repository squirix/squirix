using System;
using System.Collections.Generic;
using System.IO;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Composition;
using Squirix.Server.IntegrationTests.Support;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Hosting;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Mtls;
using Squirix.Server.TestKit.Networking;
using StackExchange.Redis;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.IntegrationTests.Cluster.Replication.CatalogElectionHostingTests;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>Verifies native range discovery and single-ingress RESP routing across a data election.</summary>
[ParallelLimiter<CatalogHostingLimit>]
public sealed class CatalogRespDiscoveryHostingTests : NodeIntegrationTestBase
{
    private const string Refusal = "ERR Redis Cluster discovery is unavailable for range routing";

    /// <summary>A warmed TLS Redis client keeps two co-located groups routed independently when only one copy fails.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task RedisClientDiscoversServingPrimaries(CancellationToken token)
    {
        Squirix.Server.TestKit.ClusterNode[] nodes = [new("n1", GetNextHttpUri()), new("n2", GetNextHttpUri()), new("n3", GetNextHttpUri())];
        ClusterIdentity? identity = null;
        var peers = ClusterIdentity.CreatePeers(nodes, ref identity);
        using var ownedIdentity = identity!;
        var cluster = new Guid(237, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
        var manifest = RangeHostingManifest.Create(cluster, [Voter(peers[0], 1), Voter(peers[1], 2), Voter(peers[2], 3)]);
        using var firstDirectory = new TempDirectory("resp-catalog-first");
        using var secondDirectory = new TempDirectory("resp-catalog-second");
        using var thirdDirectory = new TempDirectory("resp-catalog-third");
        using var bootstrap = new TempDirectory("resp-catalog-genesis");
        var path = Path.Join(bootstrap, "genesis.json");
        try
        {
            await File.WriteAllBytesAsync(path, JsonSerializer.SerializeToUtf8Bytes(manifest, CatalogGenesisJsonContext.Default.GenesisManifest), token);
            var firstResp = manifest.Voters[0].RespAddress;
            var secondResp = manifest.Voters[1].RespAddress;
            await using var first = await StartVoterAsync(ownedIdentity, (nodes[0], peers), path, firstDirectory, token, configuration: (firstResp, null, null, null));
            await using var second = await StartVoterAsync(ownedIdentity, (nodes[1], peers), path, secondDirectory, token, configuration: (secondResp, null, null, null));
            var view = first.Services.Require<CatalogHostState>();
            await view.WaitUntilAsync(static state => state.Current?.Ranges is { Revision: > 0 }, TimeSpan.FromSeconds(40), TimeProvider.System, token);
            await VerifyNativeAsync(manifest, token);
            var (moving, stationary) = await CoLocatedGroupsAsync(nodes[0].Uri, token);
            var ingress = moving.Leader == nodes[0].Uri ? secondResp : firstResp;
            await VerifyPipelineAsync(ingress, null, token);
            await using var client = await ConnectRedisAsync(ingress, token);
            await VerifyRedisAsync(client, ingress, token);
            await VerifyRangeCommandsAsync(ingress, moving.Leader == nodes[0].Uri ? firstResp : secondResp, moving.Key, stationary.Key, token);
            var database = client.GetDatabase();
            _ = await Assert.That(await database.StringSetAsync(moving.Key, "moving-group").WaitAsync(token)).IsTrue();
            _ = await Assert.That(await database.StringSetAsync(stationary.Key, "stationary-group").WaitAsync(token)).IsTrue();

            var owner = moving.Leader == nodes[0].Uri ? first : second;
            var thirdResp = manifest.Voters[2].RespAddress;
            await using var third = await StartVoterAsync(ownedIdentity, (nodes[2], peers), path, thirdDirectory, token, configuration: (thirdResp, null, null, null));
            await WaitForSharedPrefixAsync(owner.Services, third.Services, moving.Group, token);
            moving = await ConfirmOwnerAsync(nodes[0].Uri, moving, token);
            stationary = await ConfirmOwnerAsync(nodes[0].Uri, stationary, token);
            await FailOneReplicaAsync(owner, moving, token);
            await VerifyIndependentRoutesAsync(database, nodes[2].Uri, (moving, stationary), token);
            await VerifyPipelineAsync(thirdResp, null, token);
        }
        finally
        {
            CatalogListenPorts.Return(ListenPortPool.IntegrationTests, nodes, manifest.Voters);
        }
    }

    /// <summary>Routing metadata remains private both before and after a real TLS connection authenticates.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task AuthenticatedIngressRejectsDiscovery(CancellationToken token)
    {
        var ports = new HeldPort[6];
        try
        {
            for (var i = 0; i < ports.Length; i++)
                ports[i] = ListenPortPool.IntegrationTests.HoldPort();
            Squirix.Server.TestKit.ClusterNode[] nodes = [new("n1", ports[0].HttpUri), new("n2", ports[1].HttpUri), new("n3", ports[2].HttpUri)];
            var addresses = new Uri[3];
            for (var i = 0; i < addresses.Length; i++)
            {
                addresses[i] = new UriBuilder(ports[i + 3].HttpUri) { Scheme = "rediss" }.Uri;
                ports[i + 3].Dispose();
            }

            var credentials = TestJwtHelper.CreateRandomCredentials();
            var password = TestJwtHelper.CreateBearerToken(credentials);
            using var directory = new TempDirectory("resp-auth-discovery");
            await using var cluster = TestCluster<ClusterStartOptions>.CreateDynamic(nodes, addresses);
            _ = await cluster.StartAllAsync(
            node => new ClusterStartOptions
            {
                ReplicaCount = 3,
                AutomaticFailoverEnabled = true,
                QuorumReadsEnabled = true,
                Security = TestNodeSecurityOptions.FromJwtCredentials(credentials),
                DataDir = Path.Join(directory, node),
            },
            cancellationToken: token);
            _ = await DynamicTopologyProbe.ReadInitialMapAsync(nodes[0].Uri, 3, token, password);
            await VerifyPipelineAsync(addresses[0], password, token);
        }
        finally
        {
            foreach (var port in ports)
                port?.Return();
        }
    }

    internal static async Task<(GroupRoute Moving, GroupRoute Stationary)> CoLocatedGroupsAsync(Uri seed, CancellationToken token)
    {
        var keys = await DynamicTopologyProbe.ReadGroupKeysAsync(seed, 3, token);
        var routes = new Dictionary<Uri, GroupRoute>();
        foreach (var (expected, key) in keys)
        {
            var (group, epoch, _) = await DynamicTopologyProbe.ReadOwnershipAsync(seed, key, 1, token);
            _ = await Assert.That(group).IsEqualTo(expected);
            var (leader, term) = await DynamicTopologyProbe.FindLeaderAsync(seed, key, epoch, null, token);
            var route = new GroupRoute(key, group, epoch, leader, term);
            if (routes.TryGetValue(leader, out var prior))
                return (prior, route);
            routes.Add(leader, route);
        }

        throw new InvalidOperationException("Three data groups on two live nodes must share a physical primary.");
    }

    internal static async Task WaitForSharedPrefixAsync(IServiceProvider leader, IServiceProvider backup, string group, CancellationToken token)
    {
        var replicas = leader.Require<ReplicaGroupRegistry>();
        _ = await Assert.That(replicas.TryGetLog(group, out var log)).IsTrue();
        var commit = (await log!.GetStatusAsync(token)).CommitIndex;
        _ = await Assert.That(commit).IsGreaterThan(1UL);
        var committedTerm = await log.GetTermAtAsync(commit, token);
        var observer = backup.Require<ReplicaGroupRegistry>();
        await (observer, group, commit, committedTerm).WaitUntilValueAsync(
            static async (state, stopping) => state.observer.TryGetLog(state.group, out var copy) &&
                                              (await copy.GetStatusAsync(stopping)).LastLogIndex >= state.commit &&
                                              await copy.GetTermAtAsync(state.commit, stopping) == state.committedTerm,
            TimeSpan.FromSeconds(25),
            token);
    }

    private static async Task VerifyPipelineAsync(Uri endpoint, string? password, CancellationToken token)
    {
        await using var socket = await RespSocketProbe.ConnectAsync(endpoint, token);
        string[][] commands =
        [
            ["CLUSTER", "SLOTS"], ["CLUSTER", "SHARDS"], ["CLUSTER", "NODES"], ["CLUSTER", "INFO"],
            ["CLUSTER", "KEYSLOT", "private{key}"], ["CLUSTER", "MYID"], ["aSkInG"], ["PING"],
        ];
        if (password != null)
        {
            var unauthenticated = await socket.SendPipelineAsync(commands, token);
            foreach (var response in unauthenticated)
                _ = await Assert.That(response).IsEqualTo("-NOAUTH Authentication required.");

            _ = await Assert.That(await socket.SendAsync(token, "AUTH", "default", password)).IsEqualTo("+OK");
        }

        var replies = await socket.SendPipelineAsync(commands, token);
        for (var i = 0; i < commands.Length - 1; i++)
            _ = await Assert.That(replies[i]).IsEqualTo("-" + Refusal);
        _ = await Assert.That(replies[^1]).IsEqualTo("+PONG");
    }

    private static async Task VerifyRangeCommandsAsync(Uri ingress, Uri leader, string key, string other, CancellationToken token)
    {
        await using var writer = await RespSocketProbe.ConnectAsync(ingress, token);
        await using var witness = await RespSocketProbe.ConnectAsync(leader, token);
        _ = await Assert.That(await writer.SendAsync(token, "SET", key, "first", "NX", "EX", "300")).IsEqualTo("+OK");
        _ = await Assert.That(await writer.SendAsync(token, "SETNX", key, "wrong")).IsEqualTo(":0");
        _ = await Assert.That(await writer.SendAsync(token, "SET", key, "wrong", "NX")).IsEqualTo("$-1");
        _ = await Assert.That(await witness.SendAsync(token, "GET", key)).IsEqualTo("first");
        _ = await Assert.That(await writer.SendAsync(token, "SET", key, "second", "XX", "PX", "300000")).IsEqualTo("+OK");
        _ = await Assert.That(await witness.SendAsync(token, "GET", key)).IsEqualTo("second");
        _ = await Assert.That(await writer.SendAsync(token, "EXPIRE", key, "120")).IsEqualTo(":1");
        await VerifyRemainingAsync("TTL", 120);
        _ = await Assert.That(await writer.SendAsync(token, "PEXPIRE", key, "60000")).IsEqualTo(":1");
        await VerifyRemainingAsync("PTTL", 60000);
        _ = await Assert.That(await writer.SendAsync(token, "PERSIST", key)).IsEqualTo(":1");
        _ = await Assert.That(await witness.SendAsync(token, "TTL", key)).IsEqualTo(":-1");
        _ = await Assert.That(await writer.SendAsync(token, "SETEX", key, "300", "third")).IsEqualTo("+OK");
        _ = await Assert.That(await witness.SendAsync(token, "GET", key)).IsEqualTo("third");
        _ = await Assert.That(await writer.SendAsync(token, "PSETEX", other, "300000", "neighbor")).IsEqualTo("+OK");
        _ = await Assert.That(await writer.SendAsync(token, "DEL", key, other)).StartsWith("-CROSSSLOT", StringComparison.Ordinal);
        _ = await Assert.That(await witness.SendAsync(token, "GET", key)).IsEqualTo("third");
        _ = await Assert.That(await witness.SendAsync(token, "GET", other)).IsEqualTo("neighbor");
        _ = await Assert.That(await writer.SendAsync(token, "UNLINK", key)).IsEqualTo(":1");
        _ = await Assert.That(await witness.SendAsync(token, "EXISTS", key)).IsEqualTo(":0");
        _ = await Assert.That(await writer.SendAsync(token, "SET", key, "wrong", "XX")).IsEqualTo("$-1");
        _ = await Assert.That(await writer.SendAsync(token, "SETNX", key, "new")).IsEqualTo(":1");
        _ = await Assert.That(await witness.SendAsync(token, "GET", key)).IsEqualTo("new");
        _ = await Assert.That(await writer.SendAsync(token, "DEL", key)).IsEqualTo(":1");
        _ = await Assert.That(await writer.SendAsync(token, "DEL", other)).IsEqualTo(":1");
        _ = await Assert.That(await witness.SendAsync(token, "GET", key)).IsEqualTo("$-1");
        _ = await Assert.That(await witness.SendAsync(token, "PTTL", other)).IsEqualTo(":-2");

        async Task VerifyRemainingAsync(string command, int maximum)
        {
            var reply = await witness.SendAsync(token, command, key);
            _ = await Assert.That(reply).StartsWith(":", StringComparison.Ordinal);
            var remaining = int.Parse(reply.AsSpan(1), System.Globalization.CultureInfo.InvariantCulture);
            _ = await Assert.That(remaining).IsGreaterThan(0);
            _ = await Assert.That(remaining).IsLessThanOrEqualTo(maximum);
        }
    }

    private static async Task VerifyNativeAsync(GenesisManifest manifest, CancellationToken token)
    {
        var seed = manifest.Voters[0].NativeAddress;
        var map = await DynamicTopologyProbe.ReadInitialMapAsync(seed, 3, token);
        _ = await Assert.That(map.Cluster).IsEqualTo(manifest.ClusterId.ToString("N"));
        using var channel = new PublicBinaryChannel(seed);
        var topology = await new CacheWireClient(channel).ReadTopologyAsync(2, token);
        _ = await Assert.That(topology.Version).IsEqualTo(2U);
        _ = await Assert.That(topology.Nodes.Count).IsEqualTo(3);
        foreach (var voter in manifest.Voters)
        {
            var index = 0;
            while (index < topology.Nodes.Count && !string.Equals(topology.Nodes[index].NodeId, voter.NodeId, StringComparison.Ordinal))
                index++;
            var node = index < topology.Nodes.Count ? topology.Nodes[index] : null;
            _ = await Assert.That(node).IsNotNull();
            _ = await Assert.That(node!.NativeAddress).IsEqualTo(voter.NativeAddress.AbsoluteUri);
            _ = await Assert.That(node.RespAddress).IsEqualTo(voter.RespAddress.AbsoluteUri);
        }

        foreach (var range in map.Ownership)
        {
            var index = 0;
            while (index < topology.Groups.Count && !string.Equals(topology.Groups[index].GroupId, range.Group, StringComparison.Ordinal))
                index++;
            var group = index < topology.Groups.Count ? topology.Groups[index] : null;
            _ = await Assert.That(group).IsNotNull();
            _ = await Assert.That(group!.LeaderTerm).IsGreaterThanOrEqualTo(2UL);
            _ = await Assert.That(string.Equals(group.LeaderNodeId, manifest.Voters[0].NodeId, StringComparison.Ordinal) ||
                string.Equals(group.LeaderNodeId, manifest.Voters[1].NodeId, StringComparison.Ordinal)).IsTrue();
        }
    }

    private static Task<ConnectionMultiplexer> ConnectRedisAsync(Uri seed, CancellationToken token)
    {
        var options = new ConfigurationOptions
        {
            Ssl = true,
            SslHost = "localhost",
            AbortOnConnectFail = true,
            AllowAdmin = true,
            Protocol = RedisProtocol.Resp3,
        };
        options.EndPoints.Add(seed.Host, seed.Port);
        if (LoopbackHttp.CreateTlsOptions().RemoteCertificateValidationCallback is { } validate)
            options.CertificateValidation += validate;
        return ConnectionMultiplexer.ConnectAsync(options).WaitAsync(token);
    }

    private static async Task VerifyRedisAsync(ConnectionMultiplexer client, Uri seed, CancellationToken token)
    {
        var server = client.GetServer(seed.Host, seed.Port);
        _ = await Assert.That(server.ServerType).IsEqualTo(ServerType.Standalone);
        foreach (var command in new[] { "SLOTS", "SHARDS", "NODES", "INFO" })
            await VerifyRefusalAsync(server, command, token);

        var database = client.GetDatabase();
        _ = await Assert.That(await database.StringSetAsync("redis{catalog}", "discovered").WaitAsync(token)).IsTrue();
        _ = await Assert.That((await database.StringGetAsync("redis{catalog}").WaitAsync(token)).ToString()).IsEqualTo("discovered");
    }

    private static async Task VerifyRefusalAsync(IServer server, string command, CancellationToken token)
    {
        var failure = await NodeAsyncAssert.ThrowsAsync<RedisServerException>(
            server.ExecuteAsync("CLUSTER", command), TimeSpan.FromSeconds(5), TimeProvider.System, token);
        _ = await Assert.That(failure.Message).IsEqualTo(Refusal);
    }

    private static async Task<GroupRoute> ConfirmOwnerAsync(Uri seed, GroupRoute route, CancellationToken token)
    {
        // Catch-up can span a new term. Establish the co-located leaders immediately before the fault.
        var (leader, term) = await DynamicTopologyProbe.FindLeaderAsync(seed, route.Key, route.Epoch, null, token);
        _ = await Assert.That(leader).IsEqualTo(route.Leader);
        _ = await Assert.That(term).IsGreaterThanOrEqualTo(route.Term);
        return route with { Term = term };
    }

    private static async Task FailOneReplicaAsync(ServerApplication owner, GroupRoute route, CancellationToken token)
    {
        var replicas = owner.Services.Require<ReplicaGroupRegistry>();
        var committers = owner.Services.Require<ReplicaGroupCommitters>();
        _ = await Assert.That(await replicas.RetireCatalogGroupAsync(route.Group, committers.RetireAsync, token)).IsTrue();
    }

    private static async Task VerifyIndependentRoutesAsync(
        IDatabase database, Uri seed, (GroupRoute Moving, GroupRoute Stationary) routes, CancellationToken token)
    {
        var (moved, still) = routes;
        var (successor, term) = await DynamicTopologyProbe.FindLeaderAsync(seed, moved.Key, moved.Epoch, moved.Leader, token);
        _ = await Assert.That(successor).IsNotEqualTo(moved.Leader);
        _ = await Assert.That(term).IsGreaterThan(moved.Term);
        _ = await Assert.That(await DynamicTopologyProbe.FindLeaderAsync(seed, still.Key, still.Epoch, null, token)).IsEqualTo((still.Leader, still.Term));
        _ = await Assert.That((await DynamicTopologyProbe.ReadOwnershipAsync(seed, moved.Key, moved.Epoch, token)).GroupId).IsEqualTo(moved.Group);
        _ = await Assert.That((await database.StringGetAsync(still.Key).WaitAsync(token)).ToString()).IsEqualTo("stationary-group");
        _ = await Assert.That((await ReadAfterElectionAsync(database, moved.Key, token)).ToString()).IsEqualTo("moving-group");
        _ = await Assert.That(await database.StringSetAsync(moved.Key, "after-election").WaitAsync(token)).IsTrue();
        _ = await Assert.That((await database.StringGetAsync(moved.Key).WaitAsync(token)).ToString()).IsEqualTo("after-election");
        _ = await Assert.That((await database.StringGetAsync(still.Key).WaitAsync(token)).ToString()).IsEqualTo("stationary-group");
    }

    private static async Task<RedisValue> ReadAfterElectionAsync(IDatabase database, string key, CancellationToken token)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(25), TimeProvider.System);
        using var attempt = CancellationTokenSource.CreateLinkedTokenSource(token, deadline.Token);
        while (true)
        {
            try
            {
                return await database.StringGetAsync(key).WaitAsync(attempt.Token);
            }
            catch (RedisServerException error) when (error.Message.StartsWith("TRYAGAIN ", StringComparison.Ordinal))
            {
                await Task.Delay(TimeSpan.FromMilliseconds(100), TimeProvider.System, attempt.Token);
            }
        }
    }

    internal readonly record struct GroupRoute(string Key, string Group, ulong Epoch, Uri Leader, ulong Term);
}
