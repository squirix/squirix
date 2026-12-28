using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Runtime;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Client;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Networking;
using Squirix.Testing.ClusterHosting.Cluster;
using Squirix.Testing.ClusterHosting.Fixtures.ProcessHosting;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.E2ETests.Cluster;

/// <summary>Compares placement policies at a constant replication factor and offered load.</summary>
[NotInParallel]
public sealed class PlacementSweepTests
{
    /// <summary>Replays every planned cell after all processes have stopped.</summary>
    /// <param name="token">Cancels report verification.</param>
    [Test]
    [Explicit]
    public async Task ComparePlacementAsync(CancellationToken token)
    {
        var root = PlacementSweep.Required("SQUIRIX_SWEEP_ROOT");
        var manifest = await File.ReadAllBytesAsync(PlacementSweep.Required("SQUIRIX_SWEEP_MANIFEST"), token);
        var rows = await PlacementComparison.VerifyAsync(root, manifest, await EnvironmentAsync(token), token);
        await File.WriteAllTextAsync(Path.Join(root, "comparison.json"), rows.ToJsonString(), token);
        foreach (var row in rows)
            _ = await Assert.That(row!["withinBudget"]!.GetValue<bool>()).IsTrue();
    }

    /// <summary>Changing group count must preserve voters, policy inputs and workload.</summary>
    /// <param name="replicas">The fixed voter count.</param>
    [Test]
    [Arguments(3)]
    [Arguments(5)]
    public async Task GeometryPreservesReplicaCount(int replicas)
    {
        var hosts = new JsonArray();
        for (var i = 0; i < replicas; i++)
        {
            JsonNode member = new JsonObject();
            hosts.Add(member);
        }

        var budget = new JsonObject { ["ReplicaCount"] = replicas, ["Hosts"] = hosts };
        var genesis = new JsonObject { ["PlacementBudget"] = budget };
        var input = new JsonObject
        {
            ["replicas"] = replicas,
            ["requestsPerSecond"] = 100,
            ["workers"] = 4,
            ["payloadBytes"] = 256,
            ["workload"] = "uniform",
            ["foreground"] = new JsonObject { ["ControlRequestsPerSecond"] = 100 },
        };
        var control = new PlacementSweep(input, "pinned", replicas, string.Empty);
        var sweep = new PlacementSweep(input, "automatic", 30, string.Empty);
        sweep.Configure(genesis);
        _ = await Assert.That(genesis["InitialGroups"]!.GetValue<int>()).IsEqualTo(30);
        _ = await Assert.That(budget["ReplicaCount"]!.GetValue<int>()).IsEqualTo(replicas);
        foreach (var host in hosts)
            _ = await Assert.That(host!["Foreground"]!["ControlRequestsPerSecond"]!.GetValue<int>()).IsEqualTo(100);
        _ = await Assert.That(control.Keys().AsSpan().SequenceEqual(sweep.Keys())).IsTrue();
    }

    /// <summary>Runs one isolated, predeclared group-count and policy combination.</summary>
    /// <param name="token">Cancels the experiment.</param>
    [Test]
    [Explicit]
    [Timeout(420_000)]
    public async Task MeasurePlacementAsync(CancellationToken token)
    {
        var run = await PlacementSweep.ReadAsync(token);
        var environment = await EnvironmentAsync(token);
        using var root = new TempDirectory("placement-sweep");
        var ready = Path.Join(root, "ready");
        var nodes = new List<DynamicProcessNode>(run.Replicas);
        try
        {
            for (var i = 0; i < run.Replicas; i++)
                nodes.Add(new DynamicProcessNode("n" + (i + 1).ToString(CultureInfo.InvariantCulture)) { Sweep = (run.Mode, ready) });

            await RunAsync(run, root, [.. nodes], ready, token);
        }
        finally
        {
            foreach (var node in CollectionsMarshal.AsSpan(nodes))
                node.Dispose();
        }

        await PlacementComparison.CompleteAsync(run, environment, token);
    }

    private static async Task<JsonObject> CaptureAsync(PlacementSweep run, Uri endpoint, ServerProcess[] processes, string phase, CancellationToken token)
    {
        var report = await DynamicTopologyProbe.Diagnostics.ReadPlacementAsync(endpoint, run.Replicas, token);
        report["mode"] = run.Mode;
        report["initialGroups"] = run.Groups;
        var hosts = new JsonArray();
        for (var i = 0; i < processes.Length; i++)
        {
            var node = processes[i];
            using var process = Process.GetProcessById(node.Id);
            JsonNode reading = new JsonObject { ["pid"] = node.Id, ["cpuTicks"] = process.TotalProcessorTime.Ticks, ["workingSetBytes"] = process.WorkingSet64 };
            hosts.Add(reading);
            var metrics = await node.HttpClient.GetStringAsync(new Uri(node.ManagementUri, "/metrics"), token);
            await File.WriteAllTextAsync(Path.Join(run.Results, string.Create(CultureInfo.InvariantCulture, $"{phase}-{i}.prom")), metrics, token);
        }

        report["processes"] = hosts;
        await File.WriteAllTextAsync(Path.Join(run.Results, phase + ".json"), report.ToJsonString(), token);
        return report;
    }

    private static async Task<JsonObject> EnvironmentAsync(CancellationToken token)
    {
        var host = PlacementSweep.Required("SQUIRIX_TEST_SERVER_HOST");
        var revision = PlacementSweep.Required("SQUIRIX_REBALANCE_REVISION");
        if (!Path.IsPathFullyQualified(host) || !string.Equals(Path.GetFileName(host), "placement-host.dll", StringComparison.Ordinal))
            throw new InvalidDataException("Expected the absolute path of the dedicated placement host.");

        var hashes = new JsonObject();
        foreach (var path in new[] { host, Path.Join(Path.GetDirectoryName(host), "Squirix.Server.dll"), Path.Join(AppContext.BaseDirectory, "Squirix.E2ETests.dll") })
        {
            var version = FileVersionInfo.GetVersionInfo(path).ProductVersion;
            if (version?.EndsWith("+" + revision, StringComparison.Ordinal) != true)
                throw new InvalidDataException($"Sweep binary does not match the declared revision: {Path.GetFileName(path)}.");

            await using var file = File.OpenRead(path);
            hashes[Path.GetFileName(path)] = Convert.ToHexString(await SHA256.HashDataAsync(file, token));
        }

        return new JsonObject
        {
            ["revision"] = revision,
            ["binaries"] = hashes,
            ["machine"] = Environment.MachineName,
            ["os"] = RuntimeInformation.OSDescription,
            ["architecture"] = Enum.GetName(RuntimeInformation.ProcessArchitecture),
            ["runtime"] = RuntimeInformation.FrameworkDescription,
            ["processors"] = Environment.ProcessorCount,
            ["serverGc"] = GCSettings.IsServerGC,
            ["memoryLimit"] = GC.GetGCMemoryInfo().TotalAvailableMemoryBytes,
        };
    }

    private static async Task MeasureAsync(PlacementSweep run, Uri endpoint, ServerProcess[] processes, CancellationToken token)
    {
        await DynamicTopologyProbe.WaitForServingGroupsAsync(endpoint, run.Groups, token);
        var options = new SquirixClientOptions();
        options.Endpoints.Add(endpoint);
        await using var client = await SquirixClient.ConnectAsync(options, DynamicProcessTls.CreateClientOptions(), token);
        var cache = await client.GetCacheAsync<string>("placement-sweep", token);
        var keys = run.Keys();
        var value = new string('v', run.PayloadBytes);
        var distinct = new HashSet<string>(keys, StringComparer.Ordinal);
        foreach (var key in distinct)
            await cache.SetAsync(key, value, cancellationToken: token);

        var before = await CaptureAsync(run, endpoint, processes, "before", token);
        _ = await Assert.That(before["groups"]!.GetValue<int>()).IsEqualTo(run.Groups);
        _ = await Assert.That(before["owners"]!.GetValue<int>()).IsEqualTo(run.Groups);
        var samples = await PlacementLoad.RunAsync(run.Schedule, cache, keys, value, token);
        var after = await CaptureAsync(run, endpoint, processes, "after", token);
        await PlacementLoadReport.SaveAsync(run.Results, run.Schedule, samples, token);
        if (!string.Equals(run.Mode, "automatic", StringComparison.Ordinal))
            _ = await Assert.That(after["mapRevision"]!.GetValue<ulong>()).IsEqualTo(before["mapRevision"]!.GetValue<ulong>());

        foreach (var key in distinct)
        {
            var read = await cache.GetValueAsync(key, token);
            _ = await Assert.That(read.Found).IsTrue();
            _ = await Assert.That(read.Value).IsEqualTo(value);
        }
    }

    private static async Task RunAsync(PlacementSweep run, string root, DynamicProcessNode[] nodes, string ready, CancellationToken token)
    {
        var cluster = new Guid(622, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
        var path = Path.Join(root, "genesis.json");
        await DynamicDeployment.WriteGenesisAsync((root, path, cluster), nodes, token);
        var genesis = JsonNode.Parse(await File.ReadAllTextAsync(path, token))!.AsObject();
        run.Configure(genesis);
        await File.WriteAllTextAsync(path, genesis.ToJsonString(), token);
        var starts = new Task<ServerProcess>[nodes.Length];
        for (var i = 0; i < nodes.Length; i++)
            starts[i] = nodes[i].StartAsync(root, cluster, path, nodes.Length, token);

        try
        {
            var processes = await DynamicProcessNode.AwaitClusterStartupAsync(cluster, nodes, starts);
            using var deadline = CancellationTokenSource.CreateLinkedTokenSource(token);
            deadline.CancelAfter(TimeSpan.FromSeconds(45));
            while (!File.Exists(ready))
                await Task.Delay(TimeSpan.FromMilliseconds(100), TimeProvider.System, deadline.Token);

            _ = await Assert.That(await File.ReadAllTextAsync(ready, token)).IsEqualTo(run.Mode);
            await MeasureAsync(run, nodes[0].Uri, processes, token);
        }
        finally
        {
            await DynamicProcessNode.DisposeStartedAsync(starts);
        }
    }
}
