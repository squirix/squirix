using System;
using System.Globalization;
using System.IO;
using System.Text.Json;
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
    /// <param name="replicaCount">The number of data members per group.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(3)]
    [Arguments(4)]
    [Arguments(5)]
    [Timeout(100_000)]
    public async Task ClientRecoversAfterSeedAndLeaderExit(int replicaCount, CancellationToken token)
    {
        using var directory = new TempDirectory("native-dynamic-process");
        var nodes = new DynamicProcessNode[replicaCount];
        try
        {
            for (var index = 0; index < nodes.Length; index++)
                nodes[index] = new DynamicProcessNode(string.Create(CultureInfo.InvariantCulture, $"n{index + 1}"));

            await RunClusterAsync(directory, nodes, token);
        }
        finally
        {
            foreach (var node in nodes)
                node?.Dispose();
        }
    }

    private static async Task RunClusterAsync(string directory, DynamicProcessNode[] nodes, CancellationToken token)
    {
        var clusterId = Guid.NewGuid();
        var path = Path.Join(directory, "genesis.json");
        var voters = new JsonArray();
        var replicas = new JsonArray();
        for (var i = 0; i < nodes.Length; i++)
        {
            JsonNode member = nodes[i].Describe();
            (i < 3 ? voters : replicas).Add(member);
        }

        var genesis = new JsonObject { ["Version"] = 1, ["ClusterId"] = clusterId, ["Voters"] = voters };
        if (replicas.Count > 0)
            genesis["DataMembers"] = replicas;

        await File.WriteAllTextAsync(path, genesis.ToJsonString(), token);
        await File.WriteAllTextAsync(Path.Join(directory, "ca.pem"), SharedClusterCertificates.ClusterAuthority.ExportCertificatePem(), token);
        foreach (var node in nodes)
            await File.WriteAllBytesAsync(Path.Join(directory, node.NodeId + ".pfx"), SharedClusterCertificates.GetNodePfx(node.NodeId), token);

        var starting = new Task<ServerProcess>[nodes.Length];
        for (var i = 0; i < starting.Length; i++)
            starting[i] = nodes[i].StartAsync(directory, clusterId, path, nodes.Length, token);

        try
        {
            var processes = await Task.WhenAll(starting);
            await VerifyMetadataGroupsAsync(processes, token);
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

    private static async Task VerifyMetadataGroupsAsync(ServerProcess[] processes, CancellationToken token)
    {
        for (var i = 0; i < processes.Length; i++)
        {
            var process = processes[i];
            await using var stream = await process.HttpClient.GetStreamAsync(new Uri(process.ManagementUri, "/health/ready/details"), token);
            using var details = await JsonDocument.ParseAsync(stream, cancellationToken: token);
            var hasMetadata = false;
            foreach (var group in details.RootElement.GetProperty("replicaGroups").EnumerateArray())
                hasMetadata |= string.Equals(group.GetProperty("groupId").GetString(), "cluster-catalog", StringComparison.Ordinal);

            _ = await Assert.That(hasMetadata).IsEqualTo(i < 3);
        }
    }

    private static async Task VerifyRecoveryAsync(ServerProcess[] processes, CancellationToken token)
    {
        var (key, leader) = await DynamicTopologyProbe.FindRouteAsync(processes[0].Uri, processes.Length, token);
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
