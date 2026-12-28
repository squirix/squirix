using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Net.Http;
using System.Net.Http.Headers;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Client;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Hosting;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Networking;
using Squirix.Testing.ClusterHosting.Cluster;
using Squirix.Testing.ClusterHosting.Fixtures.ProcessHosting;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using TUnit.Core.Exceptions;

namespace Squirix.E2ETests.Cluster;

/// <summary>Checks the management view against client routing in independent processes.</summary>
[Explicit]
[NotInParallel]
public sealed partial class ManagementProcessTests
{
    private enum Scenario
    {
        Transfer = 1,
        Move = 2,
        Expand = 3,
    }

    /// <summary>Hosts a single node for the parent test without enabling management credentials in the shipped CLI.</summary>
    /// <param name="token">Cancels the child.</param>
    /// <exception cref="SkipTestException">Only the parent fixture starts the member.</exception>
    [Test]
    public Task HostMember(CancellationToken token) =>
        Environment.GetEnvironmentVariable("SQUIRIX_TEST_MANAGEMENT") is { Length: > 0 } secret
            ? ManagementProcessHost.RunAsync(secret, token)
            : throw new SkipTestException("Start the member from its parent process fixture.");

    /// <summary>Verifies that a host built before manual controls refuses each opt-in independently.</summary>
    /// <param name="flag">The new genesis field sent to the older host.</param>
    /// <param name="token">Cancels startup.</param>
    /// <exception cref="InvalidOperationException">The legacy host path is missing.</exception>
    [Test]
    [Arguments("EnableLeadershipTransfers")]
    [Arguments("EnablePlacementEvaluations")]
    [Timeout(40_000)]
    public async Task LegacyHostRejectsManualControl(string flag, CancellationToken token)
    {
        if (string.IsNullOrEmpty(Environment.GetEnvironmentVariable("SQUIRIX_TEST_SERVER_HOST")))
            throw new InvalidOperationException("Set SQUIRIX_TEST_SERVER_HOST to a host built before manual controls.");

        using var root = new TempDirectory("management-legacy");
        using var first = new DynamicProcessNode("n1");
        using var second = new DynamicProcessNode("n2");
        using var third = new DynamicProcessNode("n3");
        var cluster = Guid.NewGuid();
        var path = Path.Join(root, "genesis.json");
        await DynamicDeployment.WriteGenesisAsync((root, path, cluster), [first, second, third], token);
        var manifest = JsonNode.Parse(await File.ReadAllTextAsync(path, token))!;
        var original = manifest.ToJsonString();
        manifest[flag] = true;
        await File.WriteAllTextAsync(path, manifest.ToJsonString(), token);
        var failure = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException>(LaunchAsync(), TimeSpan.FromSeconds(25), TimeProvider.System, token);
        _ = await Assert.That(failure.Message).Contains("Explicit genesis manifest format is invalid.", StringComparison.Ordinal);
        await File.WriteAllTextAsync(path, original, token);
        var nodes = new[] { first, second, third };
        var starts = new Task<ServerProcess>[nodes.Length];
        for (var i = 0; i < starts.Length; i++)
            starts[i] = nodes[i].StartAsync(root, cluster, path, nodes.Length, token);
        try
        {
            _ = await DynamicProcessNode.AwaitClusterStartupAsync(cluster, nodes, starts);
            await DynamicTopologyProbe.WaitForServingGroupsAsync(first.Uri, 3, token);
        }
        finally
        {
            await DynamicProcessNode.DisposeStartedAsync(starts);
        }

        return;

        async Task LaunchAsync()
        {
            await using var unexpected = await first.StartAsync(root, cluster, path, 3, token);
        }
    }

    /// <summary>Cross-checks every founding range and reads acknowledged values after a leader exit.</summary>
    /// <param name="token">Cancels the process schedule.</param>
    [Test]
    [Timeout(100_000)]
    public Task EightGroupsSurviveLeaderExit(CancellationToken token) => RunAsync(Scenario.Transfer, token);

    /// <summary>Moves a serving replica to a fourth host and retires it.</summary>
    /// <param name="token">Cancels the scenario.</param>
    [Test]
    [Timeout(150_000)]
    public Task JoinedVoterRetires(CancellationToken token) => RunAsync(Scenario.Move, token);

    /// <summary>Declares a ninth group and verifies routing after expansion.</summary>
    /// <param name="token">Cancels the scenario.</param>
    [Test]
    [Timeout(150_000)]
    public Task EmptyGroupAcquiresRanges(CancellationToken token) => RunAsync(Scenario.Expand, token);

    private static async Task RunAsync(Scenario scenario, CancellationToken token)
    {
        using var root = new TempDirectory("management-process");
        var cluster = Guid.NewGuid();
        var secret = Guid.NewGuid().ToString("N");
        using var first = new DynamicProcessNode("n1") { ManagementSecret = secret };
        using var second = new DynamicProcessNode("n2") { ManagementSecret = secret };
        using var third = new DynamicProcessNode("n3") { ManagementSecret = secret };
        DynamicProcessNode[] nodes = [first, second, third];
        var path = Path.Join(root, "genesis.json");
        await DynamicDeployment.WriteGenesisAsync((root, path, cluster), nodes, token);
        await ConfigureGenesisAsync(path, token);
        var starts = new Task<ServerProcess>[nodes.Length];
        for (var index = 0; index < nodes.Length; index++)
            starts[index] = nodes[index].StartAsync(root, cluster, path, 3, token);

        try
        {
            var processes = await DynamicProcessNode.AwaitClusterStartupAsync(cluster, nodes, starts);
            await DynamicTopologyProbe.WaitForServingGroupsAsync(first.Uri, 8, token);
            ServerProcess? leader = null;
            var ids = new HashSet<int>();
            var options = new SquirixClientOptions();
            for (var i = 0; i < processes.Length; i++)
            {
                var process = processes[i];
                _ = await Assert.That(ids.Add(process.Id)).IsTrue();
                options.Endpoints.Add(nodes[i].Uri);
                var view = await ReadAsync(process, secret, token);
                _ = await Assert.That(view.GetProperty("clusterId").GetGuid()).IsEqualTo(cluster);
                _ = await Assert.That(view.GetProperty("reportingNodeIncarnation").GetGuid()).IsEqualTo(nodes[i].Describe()["Incarnation"]!.GetValue<Guid>());
                _ = await Assert.That(view.GetProperty("replicaCount").GetInt32()).IsEqualTo(3);
                if (view.GetProperty("metadataGroup").GetProperty("localReplica").GetProperty("hasRecentQuorumContact").GetBoolean())
                    leader = process;
                await VerifyAsync(view, await ReadMapAsync(root, process.Id, token), nodes[i].Uri, token);
                TestContext.GetRequiredCurrent().Output.WriteLine($"cluster={cluster} pid={process.Id} topology={view}");
            }

            _ = await Assert.That(leader).IsNotNull();
            if (scenario == Scenario.Expand)
            {
                await Membership.ExpandAsync((leader!, secret), first.Uri, token);
            }
            else if (scenario == Scenario.Move)
            {
                await Membership.MoveAsync((leader!, secret), options, (root, cluster, first), token);
            }
            else
            {
                var stopped = await VerifyExitAsync(options, nodes, processes, (leader!, secret), token);
                await RestartVoterAsync((root, cluster, secret), stopped, token);
            }
        }
        finally
        {
            await DynamicProcessNode.DisposeStartedAsync(starts);
        }
    }

    private static async Task RestartVoterAsync((string Root, Guid Cluster, string Secret) deployment, DynamicProcessNode stopped, CancellationToken token)
    {
        var (root, cluster, secret) = deployment;
        await using var restarted = await stopped.StartAsync(root, cluster, null, 3, token);
        var recovered = await ReadAsync(restarted, secret, token);
        _ = await Assert.That(recovered.GetProperty("reportingNodeIncarnation").GetGuid()).IsEqualTo(stopped.Describe()["Incarnation"]!.GetValue<Guid>());
        _ = await Assert.That(recovered.GetProperty("clusterId").GetGuid()).IsEqualTo(cluster);
        await DynamicTopologyProbe.WaitForServingGroupsAsync(stopped.Uri, 8, token);
        var map = await ReadMapAsync(root, restarted.Id, token);
        await VerifyAsync(recovered, map, restarted.Uri, token);
    }

    private static async Task<JsonNode> ReadMapAsync(string root, int pid, CancellationToken token)
    {
        var file = Path.Join(root, $"observed-{pid}.json");
        while (!File.Exists(file))
            await Task.Delay(50, token);
        return JsonNode.Parse(await File.ReadAllTextAsync(file, token))!;
    }

    private static async Task ConfigureGenesisAsync(string path, CancellationToken token)
    {
        var manifest = JsonNode.Parse(await File.ReadAllTextAsync(path, token))!;
        manifest["InitialGroups"] = 8;
        manifest["EnableLeadershipTransfers"] = true;
        manifest["EnablePlacementEvaluations"] = true;
        foreach (var host in manifest["PlacementBudget"]!["Hosts"]!.AsArray())
        {
            host!["Foreground"] = new JsonObject
            {
                ["DiskBytesPerSecond"] = 1L << 30,
                ["ReservedDiskBytesPerSecond"] = 0,
                ["ControlP99Ticks"] = TimeSpan.TicksPerSecond,
                ["ControlRequestsPerSecond"] = 10,
            };
        }

        await File.WriteAllTextAsync(path, manifest.ToJsonString(), token);
    }

    private static async Task<DynamicProcessNode> VerifyExitAsync(
        SquirixClientOptions options,
        DynamicProcessNode[] nodes,
        ServerProcess[] processes,
        (ServerProcess Leader, string Secret) catalog,
        CancellationToken token)
    {
        await using var sdk = await SquirixClient.ConnectAsync(options, DynamicProcessTls.CreateClientOptions(), token);
        var cache = await sdk.GetCacheAsync<string>("markers", token);
        var keys = await DynamicTopologyProbe.ReadGroupKeysAsync(nodes[0].Uri, 8, token);
        _ = await Assert.That(keys.Count).IsEqualTo(8);
        string? marker = null;
        foreach (var pair in keys)
        {
            await cache.SetAsync(pair.Value, pair.Key, cancellationToken: token);
            marker = pair.Value;
        }

        await TransferAsync(catalog, nodes, cache, keys, token);
        var (primary, term) = await DynamicTopologyProbe.FindLeaderAsync(nodes[0].Uri, marker!, 1, null, token);
        await DynamicDeployment.FindProcess(processes, primary).StopAsync(token);
        var survivor = primary == nodes[0].Uri ? nodes[1] : nodes[0];
        var (_, successor) = await DynamicTopologyProbe.FindLeaderAsync(survivor.Uri, marker!, 1, primary, token, term);
        _ = await Assert.That(successor).IsGreaterThan(term);
        foreach (var pair in keys)
            _ = await Assert.That((await cache.GetValueAsync(pair.Value, token)).Value).IsEqualTo(pair.Key);

        foreach (var node in nodes)
        {
            if (node.Uri == primary)
                return node;
        }

        throw new InvalidOperationException("The stopped voter was outside the founding set.");
    }

    private static async Task<JsonElement> ReadAsync(ServerProcess process, string secret, CancellationToken token, string path = "topology")
    {
        using var request = new HttpRequestMessage(HttpMethod.Get, new Uri(process.ManagementUri, "/cluster/v1/" + path));
        request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", secret);
        using var response = await process.HttpClient.SendAsync(request, token);
        _ = response.EnsureSuccessStatusCode();
        using var document = JsonDocument.Parse(await response.Content.ReadAsStringAsync(token));
        return document.RootElement.GetProperty("data").Clone();
    }

    private static async Task VerifyAsync(JsonElement view, JsonNode embedded, Uri seed, CancellationToken token)
    {
        _ = await Assert.That(view.GetProperty("dataGroups").GetArrayLength()).IsEqualTo(8);
        var owners = new HashSet<Guid>();
        foreach (var group in view.GetProperty("dataGroups").EnumerateArray())
        {
            _ = await Assert.That(group.GetProperty("voterIds").GetArrayLength()).IsEqualTo(3);
            var sample = group.GetProperty("localReplica");
            if (sample.ValueKind != JsonValueKind.Null)
            {
                _ = await Assert.That(sample.GetProperty("currentTerm").GetString()).IsNotEqualTo("0");
                _ = await Assert.That(sample.GetProperty("lastAppliedIndex").GetString()).IsNotEqualTo("0");
            }
        }

        UInt128 cursor = 0;
        foreach (var range in view.GetProperty("ranges").EnumerateArray())
        {
            var start = UInt128.Parse(range.GetProperty("startInclusive").GetString()!, CultureInfo.InvariantCulture);
            var end = UInt128.Parse(range.GetProperty("endExclusive").GetString()!, CultureInfo.InvariantCulture);
            _ = await Assert.That(start).IsEqualTo(cursor);
            var owner = range.GetProperty("ownerGroupId").GetGuid();
            _ = await Assert.That(owners.Add(owner)).IsTrue();
            _ = await Assert.That(embedded[range.GetProperty("rangeId").GetString()!]!.GetValue<Guid>()).IsEqualTo(owner);
            var key = DynamicTopologyProbe.FindRangeKey("marker-", start, end)!;
            var (groupId, epoch, _) = await DynamicTopologyProbe.ReadOwnershipAsync(seed, key, 1, token);
            _ = await Assert.That(Guid.Parse(groupId)).IsEqualTo(owner);
            _ = await Assert.That(epoch).IsEqualTo(ulong.Parse(range.GetProperty("ownershipEpoch").GetString()!, CultureInfo.InvariantCulture));
            cursor = end;
        }

        _ = await Assert.That(cursor).IsEqualTo((UInt128)1 << 64);
        _ = await Assert.That(owners.Count).IsEqualTo(8);
    }
}
