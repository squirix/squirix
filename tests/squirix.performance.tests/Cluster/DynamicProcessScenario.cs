using System;
using System.Globalization;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.TestKit.IO;
using Squirix.Testing.ClusterHosting.Cluster;
using Squirix.Testing.ClusterHosting.Fixtures.ProcessHosting;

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

    internal static async Task RunAsync(int replicaCount, Scenario scenario, CancellationToken token)
    {
        using var timing = new DynamicProcessTiming(scenario == Scenario.RespHandoff ? "RESP" : Enum.GetName(scenario) ?? "Unknown", replicaCount);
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
                    ObserveResp = scenario == Scenario.RespHandoff,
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

    private static async Task RunClusterAsync(
        string directory,
        DynamicProcessNode[] nodes,
        Scenario scenario,
        DynamicProcessTiming timing,
        CancellationToken token)
    {
        var clusterId = Guid.NewGuid();
        var path = Path.Join(directory, "genesis.json");
        await DynamicDeployment.WriteGenesisAsync((directory, path, clusterId), nodes, token);

        var starting = StartNodes(directory, clusterId, path, nodes, token);

        try
        {
            var processes = await DynamicProcessNode.AwaitClusterStartupAsync(clusterId, nodes, starting);
            timing.Begin("metadata readiness");
            await DynamicDeployment.VerifyMetadataGroupsAsync(processes, token);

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
}
