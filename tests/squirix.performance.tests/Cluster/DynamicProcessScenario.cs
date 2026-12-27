using System;
using System.Globalization;
using System.IO;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Squirix.PerformanceTests.Fixtures.ProcessHosting;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Mtls;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;

namespace Squirix.PerformanceTests.Cluster;

internal static class DynamicProcessScenario
{
    /// <summary>Chooses the process schedule in the shared cluster fixture.</summary>
    internal enum Scenario
    {
        /// <summary>Checks the recorded point-operation history during handoff.</summary>
        RegisterHandoff = 5,

        /// <summary>Checks Redis routing and recovery after handoff.</summary>
        RespHandoff = 7,
    }

    internal static ServerProcess FindProcess(ServerProcess[] processes, Uri leader)
    {
        foreach (var process in processes)
        {
            if (process.Uri == leader)
                return process;
        }

        throw new InvalidOperationException("The catalog advertised a leader outside this cluster.");
    }

    internal static async ValueTask<bool> HasLocalGroupAsync(ServerProcess process, string groupId, CancellationToken token)
    {
        await using var stream = await process.HttpClient.GetStreamAsync(new Uri(process.ManagementUri, "/health/ready/details"), token);
        using var details = await JsonDocument.ParseAsync(stream, cancellationToken: token);
        foreach (var group in details.RootElement.GetProperty("replicaGroups").EnumerateArray())
        {
            if (string.Equals(group.GetProperty("groupId").GetString(), groupId, StringComparison.Ordinal))
                return true;
        }

        return false;
    }

    internal static JsonObject Resources(long memory, long disk, long cpu, long network, long flush) => new()
    {
        ["Memory"] = memory,
        ["Disk"] = disk,
        ["Cpu"] = cpu,
        ["Network"] = network,
        ["Flush"] = flush,
    };

    internal static async Task RunAsync(int replicaCount, Scenario scenario, CancellationToken token)
    {
        using var timing = new DynamicProcessTiming(scenario, replicaCount);
        using var directory = new TempDirectory("native-dynamic-process");
        var nodes = new DynamicProcessNode[replicaCount];
        try
        {
            for (var index = 0; index < nodes.Length; index++)
            {
                nodes[index] = new DynamicProcessNode(
                    string.Create(CultureInfo.InvariantCulture, $"n{index + 1}"),
                    observeHandoff: true)
                {
                    ObserveRegister = scenario == Scenario.RegisterHandoff,
                    AcceptExpansion = index < 3,
                };
            }

            await RunClusterAsync(directory, nodes, scenario, timing, token);
        }
        finally
        {
            foreach (var node in nodes)
                node.Dispose();
        }
    }

    internal static async Task WriteGenesisAsync((string Directory, string Path, Guid Cluster) deployment, DynamicProcessNode[] nodes, CancellationToken token)
    {
        var voters = new JsonArray();
        var replicas = new JsonArray();
        var hosts = new JsonArray();
        for (var i = 0; i < nodes.Length; i++)
        {
            JsonNode member = nodes[i].Describe();

            // The process fixture models separate domains and deterministic resource envelopes.
            JsonNode host = new JsonObject
            {
                ["NodeId"] = nodes[i].NodeId,
                ["Incarnation"] = member["Incarnation"]!.DeepClone(),
                ["Host"] = nodes[i].NodeId,
                ["Domain"] = nodes[i].NodeId,
                ["Eligible"] = true,
                ["ReplicaLimit"] = 64,
                ["LeaderLimit"] = 32,
                ["Capacity"] = Resources(8L << 30, 64L << 30, 8 * TimeSpan.TicksPerSecond, 1L << 30, 100000),
                ["Reserved"] = Resources(0, 0, 0, 0, 0),
                ["PerReplica"] = Resources(64L << 20, 512L << 20, 1000000, 8L << 20, 1000),
            };
            hosts.Add(host);
            (i < 3 ? voters : replicas).Add(member);
        }

        var genesis = new JsonObject
        {
            ["Version"] = 2,
            ["ClusterId"] = deployment.Cluster,
            ["Voters"] = voters,
            ["InitialGroups"] = nodes.Length,
            ["PlacementBudget"] = new JsonObject
            {
                ["Version"] = 1,
                ["ReplicaCount"] = nodes.Length,
                ["GroupLimit"] = 256,
                ["MinimumDomains"] = nodes.Length,
                ["MinimumSurvivors"] = (nodes.Length / 2) + 1,
                ["Hosts"] = hosts,
            },
        };
        if (replicas.Count > 0)
            genesis["DataMembers"] = replicas;

        await File.WriteAllTextAsync(deployment.Path, genesis.ToJsonString(), token);
        await File.WriteAllTextAsync(Path.Join(deployment.Directory, "ca.pem"), SharedClusterCertificates.ClusterAuthority.ExportCertificatePem(), token);
        foreach (var node in nodes)
            await File.WriteAllBytesAsync(Path.Join(deployment.Directory, node.NodeId + ".pfx"), SharedClusterCertificates.GetNodePfx(node.NodeId), token);
    }

    private static async Task RunClusterAsync(
        string directory,
        DynamicProcessNode[] nodes,
        Scenario scenario,
        DynamicProcessTiming timing,
        CancellationToken token)
    {
        var clusterId = Guid.NewGuid();
        var path = Path.Join(directory, "genesis.json");
        await WriteGenesisAsync((directory, path, clusterId), nodes, token);

        var starting = StartNodes(directory, clusterId, path, nodes, token);

        try
        {
            var processes = await DynamicProcessNode.AwaitClusterStartupAsync(clusterId, nodes, starting);
            timing.Begin("metadata readiness");
            await VerifyMetadataGroupsAsync(processes, token);

            await (scenario switch
            {
                Scenario.RegisterHandoff => DynamicRegisterHandoff.RunAsync(directory, clusterId, nodes, processes, timing, token),
                Scenario.RespHandoff => DynamicRespHandoff.RunAsync(directory, clusterId, nodes, processes, timing, token),
                _ => throw new ArgumentOutOfRangeException(nameof(scenario), scenario, "Unknown dynamic cluster scenario."),
            });
        }
        finally
        {
            timing.Begin("cluster shutdown");
            await DynamicProcessNode.DisposeStartedAsync(starting);
        }
    }

    private static Task<ServerProcess>[] StartNodes(string directory, Guid clusterId, string path, DynamicProcessNode[] nodes, CancellationToken token)
    {
        var starting = new Task<ServerProcess>[nodes.Length];
        for (var i = 0; i < starting.Length; i++)
            starting[i] = nodes[i].StartAsync(directory, clusterId, path, nodes.Length, token);

        return starting;
    }

    private static async Task VerifyMetadataGroupsAsync(ServerProcess[] processes, CancellationToken token)
    {
        for (var i = 0; i < processes.Length; i++)
        {
            var process = processes[i];
            var hasMetadata = await HasLocalGroupAsync(process, "cluster-catalog", token);
            _ = await Assert.That(hasMetadata).IsEqualTo(i < 3);
        }
    }
}
