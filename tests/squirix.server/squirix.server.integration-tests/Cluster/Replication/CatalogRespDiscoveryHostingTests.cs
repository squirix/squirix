using System;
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
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Mtls;
using Squirix.Server.TestKit.Networking;
using StackExchange.Redis;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.IntegrationTests.Cluster.Replication.CatalogElectionHostingTests;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>Exercises the published topology through a real Redis cluster client.</summary>
public sealed class CatalogRespDiscoveryHostingTests : NodeIntegrationTestBase
{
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
        var manifest = new GenesisManifest(1, cluster, [Voter(peers[0], 1), Voter(peers[1], 2), Voter(peers[2], 3)]);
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
            await view.WaitUntilAsync(static state => state.Current?.Slots != null, TimeSpan.FromSeconds(40), TimeProvider.System, token);
            await DynamicTopologyProbe.WaitForServingGroupsAsync(nodes[0].Uri, 3, token);
            await using var client = await ConnectRedisAsync(firstResp, token);
            await VerifyRedisAsync(client, firstResp, token);
            var (moving, stationary) = await CoLocatedGroupsAsync(nodes[0].Uri, token);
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
        }
        finally
        {
            foreach (var node in nodes)
                ListenPortPool.IntegrationTests.ReleasePort(node.Uri.Port);

            foreach (var voter in manifest.Voters)
                ListenPortPool.IntegrationTests.ReleasePort(voter.RespAddress.Port);
        }
    }

    internal static async Task<(GroupRoute Moving, GroupRoute Stationary)> CoLocatedGroupsAsync(Uri seed, CancellationToken token)
    {
        string[] keys = ["redis-group-1", "redis-group-3", "redis-group-2"];
        var routes = new GroupRoute[keys.Length];
        for (var index = 0; index < keys.Length; index++)
        {
            var key = keys[index];
            var (group, epoch, _) = await DynamicTopologyProbe.ReadOwnershipAsync(seed, key, 1, token);
            var (leader, term) = await DynamicTopologyProbe.FindLeaderAsync(seed, key, epoch, null, token);
            var route = new GroupRoute(key, group, epoch, leader, term);
            for (var prior = 0; prior < index; prior++)
            {
                if (routes[prior].Leader == leader && !string.Equals(routes[prior].Group, group, StringComparison.Ordinal))
                    return (routes[prior], route);
            }

            routes[index] = route;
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
        _ = await Assert.That(server.ServerType).IsEqualTo(ServerType.Cluster);
        var slots = (RedisResult[]?)await server.ExecuteAsync("CLUSTER", "SLOTS").WaitAsync(token) ?? [];
        _ = await Assert.That(slots.Length).IsEqualTo(3);
        var shards = (RedisResult[]?)await server.ExecuteAsync("CLUSTER", "SHARDS").WaitAsync(token) ?? [];
        _ = await Assert.That(shards.Length).IsBetween(1, 2);
        var database = client.GetDatabase();
        _ = await Assert.That(await database.StringSetAsync("redis{catalog}", "discovered").WaitAsync(token)).IsTrue();
        _ = await Assert.That((await database.StringGetAsync("redis{catalog}").WaitAsync(token)).ToString()).IsEqualTo("discovered");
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
