using System;
using System.IO;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Client;
using Squirix.E2ETests.Fixtures;
using Squirix.E2ETests.Fixtures.ProcessHosting;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Mtls;
using Squirix.Server.TestKit.Networking;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.E2ETests.Cluster;

/// <summary>Exercises the exported SDK and disk-backed dynamic nodes through real child-process listeners.</summary>
[Property("Suite", "Smoke")]
public sealed class DynamicProcessTests
{
    /// <summary>A warmed client reads the confirmed value after losing its seed and serving primary in one process kill.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Timeout(100_000)]
    public async Task ClientRecoversAfterSeedAndLeaderExit(CancellationToken token)
    {
        using var directory = new TempDirectory("native-dynamic-process");
        using var first = new DynamicProcessNode("n1");
        using var second = new DynamicProcessNode("n2");
        using var third = new DynamicProcessNode("n3");
        var clusterId = Guid.NewGuid();
        var path = Path.Join(directory, "genesis.json");
        var genesis = new JsonObject { ["Version"] = 1, ["ClusterId"] = clusterId, ["Voters"] = new JsonArray(first.Describe(), second.Describe(), third.Describe()) };
        await File.WriteAllTextAsync(path, genesis.ToJsonString(), token);
        await File.WriteAllTextAsync(Path.Join(directory, "ca.pem"), SharedClusterCertificates.ClusterAuthority.ExportCertificatePem(), token);
        foreach (var node in new[] { first, second, third })
            await File.WriteAllBytesAsync(Path.Join(directory, node.NodeId + ".pfx"), SharedClusterCertificates.GetNodePfx(node.NodeId), token);
        var starting = new[] { first.StartAsync(directory, clusterId, path, token), second.StartAsync(directory, clusterId, path, token), third.StartAsync(directory, clusterId, path, token) };
        try
        {
            var processes = await Task.WhenAll(starting);
            await VerifyRecoveryAsync(processes, token);
        }
        finally
        {
            foreach (var pending in starting)
            {
                if (pending.IsCompletedSuccessfully)
                    await (await pending).DisposeAsync();
            }
        }
    }

    private static async Task VerifyRecoveryAsync(ServerProcess[] processes, CancellationToken token)
    {
        var (key, leader) = await DynamicTopologyProbe.FindRouteAsync(processes[0].Uri, token);
        var initial = FindProcess(processes, leader);
        var options = new SquirixClientOptions { ClusterRoutingEnabled = true };
        options.Endpoints.Add(initial.Uri);
        var tls = LoopbackHttp.CreateTlsOptions();
        await using var client = await SquirixClient.ConnectAsync(options, tls, token);
        var cache = await client.GetCacheAsync<string>("dynamic-process", token);
        await cache.SetAsync(key, "confirmed", cancellationToken: token);
        _ = await Assert.That((await cache.GetValueAsync(key, token)).Value).IsEqualTo("confirmed");
        await initial.StopAsync(token);
        var read = await Eventually.SucceedsAsync(
            (Cache: cache, Key: key),
            static (state, stopping) => state.Cache.GetValueAsync(state.Key, stopping),
            TimeSpan.FromSeconds(20),
            [],
            token);
        _ = await Assert.That(read.Value).IsEqualTo("confirmed");
        await cache.SetAsync(key, "after-election", cancellationToken: token);
        _ = await Assert.That((await cache.GetValueAsync(key, token)).Value).IsEqualTo("after-election");
    }

    private static ServerProcess FindProcess(ServerProcess[] processes, Uri leader)
    {
        foreach (var process in processes)
        {
            if (process.Uri == leader)
                return process;
        }

        throw new InvalidOperationException("The catalog advertised a leader outside this cluster.");
    }
}
