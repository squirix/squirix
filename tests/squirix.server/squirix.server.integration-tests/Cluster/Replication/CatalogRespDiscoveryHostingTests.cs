using System;
using System.IO;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Composition;
using Squirix.Server.IntegrationTests.Support;
using Squirix.Server.Node.Hosting;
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
    /// <summary>The Redis client negotiates cluster mode and reads topology from the advertised RESP TLS listener.</summary>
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
        using var bootstrap = new TempDirectory("resp-catalog-genesis");
        var path = Path.Join(bootstrap, "genesis.json");
        try
        {
            await File.WriteAllBytesAsync(path, JsonSerializer.SerializeToUtf8Bytes(manifest, CatalogGenesisJsonContext.Default.GenesisManifest), token);
            var firstResp = manifest.Voters[0].RespAddress;
            var secondResp = manifest.Voters[1].RespAddress;
            await using var first = await StartVoterAsync(ownedIdentity, (nodes[0], peers), path, firstDirectory, token, resp: firstResp);
            await using var second = await StartVoterAsync(ownedIdentity, (nodes[1], peers), path, secondDirectory, token, resp: secondResp);
            var view = first.Services.Require<CatalogHostState>();
            await view.WaitUntilAsync(static state => state.Current?.Slots != null, TimeSpan.FromSeconds(40), TimeProvider.System, token);
            await VerifyRedisAsync(firstResp, token);
        }
        finally
        {
            foreach (var node in nodes)
                ListenPortPool.IntegrationTests.ReleasePort(node.Uri.Port);

            foreach (var voter in manifest.Voters)
                ListenPortPool.IntegrationTests.ReleasePort(voter.RespAddress.Port);
        }
    }

    private static async Task VerifyRedisAsync(Uri seed, CancellationToken token)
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
        await using var client = await ConnectionMultiplexer.ConnectAsync(options).WaitAsync(token);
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
}
