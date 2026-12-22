using System;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Client;
using Squirix.E2ETests.Fixtures.ProcessHosting;
using Squirix.Server.TestKit.Mtls;
using Squirix.Server.TestKit.Networking;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.E2ETests.Cluster;

/// <summary>Verifies complete empty and populated expansion and cold recovery with real processes.</summary>
public sealed class DynamicWholeBalanceTests
{
    /// <summary>Balances an empty RF3 cluster before exercising every group and cold recovery.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Timeout(9_600_000)]
    public Task EmptyRfThreeExpansionBalancesAllRanges(CancellationToken token) => DynamicProcessTests.RunWholeBalanceAsync(3, false, token);

    /// <summary>Balances an empty RF5 cluster before exercising every group and cold recovery.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Timeout(9_600_000)]
    public Task EmptyRfFiveExpansionBalancesAllRanges(CancellationToken token) => DynamicProcessTests.RunWholeBalanceAsync(5, false, token);

    /// <summary>Transfers confirmed data across the entire RF3 hash space and reads it again after a cold restart.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Timeout(9_600_000)]
    public Task PopulatedRfThreeBalancesAllRanges(CancellationToken token) => DynamicProcessTests.RunWholeBalanceAsync(3, true, token);

    /// <summary>Transfers confirmed data across the entire RF5 hash space and reads it again after a cold restart.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Timeout(9_600_000)]
    public Task PopulatedRfFiveBalancesAllRanges(CancellationToken token) => DynamicProcessTests.RunWholeBalanceAsync(5, true, token);

    internal static async Task VerifyAsync(
        string directory, Guid clusterId, (DynamicProcessNode[] Nodes, ServerProcess[] Processes) cluster, bool populated, CancellationToken token)
    {
        var replicas = cluster.Nodes.Length;
        var initial = await DynamicTopologyProbe.ReadInitialMapAsync(cluster.Nodes[0].Uri, replicas, token);
        var keys = CreateSampleKeys();
        if (populated)
        {
            await using var writer = await ConnectAsync(cluster.Nodes[0].Uri, token);
            var cache = await writer.GetCacheAsync<string>("dynamic-balance", token);
            foreach (var key in keys)
                await cache.SetAsync(key, key + "-confirmed", cancellationToken: token);
        }

        using var candidate = new DynamicProcessNode("balance-candidate");
        await File.WriteAllBytesAsync(Path.Join(directory, candidate.NodeId + ".pfx"), SharedClusterCertificates.GetNodePfx(candidate.NodeId), token);
        var started = Stopwatch.GetTimestamp();
        await using var joined = await candidate.JoinAsync(directory, clusterId, cluster.Nodes[^1], replicas, token);
        var (revision, smallest, moved, ranges, voters) = await DynamicTopologyProbe.WaitForBalancedRangesAsync(joined.Uri, initial, TimeSpan.FromMinutes(150), token);
        var space = UInt128.One << 64;
        var minimum = checked((ulong)(space / (uint)(replicas + 1)));
        var remainder = space % (uint)(replicas + 1);
        _ = await Assert.That(smallest).IsEqualTo(minimum);
        _ = await Assert.That(moved).IsGreaterThanOrEqualTo(minimum);
        _ = await Assert.That(moved).IsLessThanOrEqualTo(minimum + (remainder == 0 ? 0UL : 1UL));
        _ = await Assert.That(ranges).IsLessThanOrEqualTo(2 * replicas);
        DynamicProcessNode[] nodes = [.. cluster.Nodes, candidate];
        ServerProcess[] processes = [.. cluster.Processes, joined];
        var authority = await VerifyLiveAuthorityAsync(nodes, processes, initial, revision, token);
        await VerifyDataAsync(joined.Uri, keys, populated, token);
        await VerifyFreshOperationsAsync(joined.Uri, replicas + 1, "before-restart", token);
        var recovered = await VerifyColdRestartAsync((directory, clusterId, nodes, processes), initial, authority, keys, populated, token);
        var summary = new JsonObject
        {
            ["replicas"] = replicas,
            ["workload"] = populated ? "populated" : "empty",
            ["confirmedKeys"] = populated ? keys.Length : 0,
            ["groups"] = replicas + 1,
            ["voters"] = voters,
            ["revision"] = revision,
            ["hashesPerGroup"] = smallest.ToString(CultureInfo.InvariantCulture),
            ["movedHashes"] = moved.ToString(CultureInfo.InvariantCulture),
            ["ranges"] = ranges,
            ["authority"] = authority,
            ["restart"] = recovered,
            ["seconds"] = Stopwatch.GetElapsedTime(started).TotalSeconds,
        };
        var results = Environment.GetEnvironmentVariable("SQUIRIX_DYNAMIC_TEST_RESULTS") ?? directory;
        _ = Directory.CreateDirectory(results);
        var name = string.Create(CultureInfo.InvariantCulture, $"rf{replicas}-{(populated ? "populated" : "empty")}-whole-balance.json");
        await File.WriteAllTextAsync(Path.Join(results, name), summary.ToJsonString(), token);
    }

    private static async Task<JsonObject> VerifyLiveAuthorityAsync(
        DynamicProcessNode[] nodes, ServerProcess[] processes, DynamicTopologyProbe.InitialMap initial, ulong minimumRevision, CancellationToken token)
    {
        try
        {
            return await VerifyAuthorityAsync(nodes, initial, minimumRevision, token);
        }
        catch (TimeoutException failure)
        {
            // Preserve the host tail on the live cluster too, before the fixture disposes the processes.
            using var diagnostics = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            try
            {
                var stops = new Task[processes.Length];
                for (var index = 0; index < processes.Length; index++)
                    stops[index] = processes[index].StopAsync(diagnostics.Token);

                await Task.WhenAll(stops);
                foreach (var process in processes)
                {
                    var tail = await process.ReadOutputTailAsync().WaitAsync(diagnostics.Token);
                    var message = $"Live balance diagnostics for {process.Uri}: {tail}";
                    await Console.Out.WriteLineAsync(message.AsMemory(), diagnostics.Token);
                }
            }
            catch (Exception error) when (error is IOException or InvalidOperationException or System.ComponentModel.Win32Exception or OperationCanceledException)
            {
                failure.Data["LiveBalanceDiagnosticsFailure"] = error;
            }

            throw;
        }
    }

    private static async Task<JsonObject> VerifyAuthorityAsync(DynamicProcessNode[] nodes, DynamicTopologyProbe.InitialMap initial, ulong minimumRevision, CancellationToken token)
    {
        using var limit = CancellationTokenSource.CreateLinkedTokenSource(token);
        limit.CancelAfter(TimeSpan.FromSeconds(50));
        var revision = minimumRevision;
        try
        {
            while (true)
            {
                var reference = nodes[^1];
                var expected = await DynamicTopologyProbe.ReadBalancedAuthorityAsync(reference.Uri, initial, revision, limit.Token);
                revision = expected["revision"]!.GetValue<ulong>();
                var newer = await FindNewerAuthorityAsync(nodes, initial, (expected, reference.Uri, revision), limit.Token);
                if (newer == revision)
                    return expected;

                revision = newer;
            }
        }
        catch (OperationCanceledException error) when (limit.IsCancellationRequested && !token.IsCancellationRequested)
        {
            throw new TimeoutException($"RF{initial.Ownership.Length} did not expose a settled authority map at a common revision (last observed {revision}).", error);
        }
    }

    private static async Task<ulong> FindNewerAuthorityAsync(
        DynamicProcessNode[] nodes, DynamicTopologyProbe.InitialMap initial, (JsonObject Snapshot, Uri Endpoint, ulong Revision) reference, CancellationToken token)
    {
        var reads = new Task<JsonObject>[nodes.Length - 1];
        for (var index = 0; index < reads.Length; index++)
            reads[index] = DynamicTopologyProbe.ReadBalancedAuthorityAsync(nodes[index].Uri, initial, reference.Revision, token);

        var snapshots = await Task.WhenAll(reads);
        var newest = reference.Revision;
        foreach (var snapshot in snapshots)
            newest = Math.Max(newest, snapshot["revision"]!.GetValue<ulong>());

        if (newest > reference.Revision)
            return newest;

        for (var index = 0; index < snapshots.Length; index++)
        {
            var actual = snapshots[index];
            var context = $"{nodes[index].Uri} and {reference.Endpoint} at revision {reference.Revision}";
            _ = await Assert.That(JsonNode.DeepEquals(actual["mapRevision"], reference.Snapshot["mapRevision"])).IsTrue();
            _ = await Assert.That(JsonNode.DeepEquals(actual["configurations"], reference.Snapshot["configurations"])).IsTrue();
            _ = await Assert.That(JsonNode.DeepEquals(actual["ownership"], reference.Snapshot["ownership"])).IsTrue()
                .Because($"{context}. Ownership maps: {actual["ownership"]} and {reference.Snapshot["ownership"]}");
            _ = await Assert.That(JsonNode.DeepEquals(actual["voters"], reference.Snapshot["voters"])).IsTrue()
                .Because($"{context}. Voter maps: {actual["voters"]} and {reference.Snapshot["voters"]}");
        }

        return reference.Revision;
    }

    private static async Task<JsonObject> VerifyColdRestartAsync(
        (string Directory, Guid Cluster, DynamicProcessNode[] Nodes, ServerProcess[] Processes) cluster,
        DynamicTopologyProbe.InitialMap initial,
        JsonObject authority,
        string[] keys,
        bool populated,
        CancellationToken token)
    {
        var stops = new Task[cluster.Processes.Length];
        for (var i = 0; i < stops.Length; i++)
            stops[i] = cluster.Processes[i].StopAsync(token);

        await Task.WhenAll(stops);
        var starts = new Task<ServerProcess>[cluster.Nodes.Length];
        for (var i = 0; i < starts.Length; i++)
            starts[i] = cluster.Nodes[i].StartAsync(cluster.Directory, cluster.Cluster, null, starts.Length - 1, token);

        var restoredAuthority = false;
        try
        {
            _ = await Task.WhenAll(starts);
            var restored = await VerifyAuthorityAsync(cluster.Nodes, initial, authority["revision"]!.GetValue<ulong>(), token);
            _ = await Assert.That(JsonNode.DeepEquals(restored["configurations"], authority["configurations"])).IsTrue();
            _ = await Assert.That(JsonNode.DeepEquals(restored["ownership"], authority["ownership"])).IsTrue();
            _ = await Assert.That(JsonNode.DeepEquals(restored["voters"], authority["voters"])).IsTrue();
            restoredAuthority = true;
            await VerifyDataAsync(cluster.Nodes[^1].Uri, keys, populated, token);
            await VerifyFreshOperationsAsync(cluster.Nodes[^1].Uri, starts.Length, "after-restart", token);
            return new JsonObject
            {
                ["seedless"] = true,
                ["startedNodes"] = starts.Length,
                ["readbackKeys"] = keys.Length,
                ["authority"] = restored,
                ["freshOperationsGroups"] = starts.Length,
            };
        }
        finally
        {
            foreach (var start in starts)
            {
                if (!start.IsCompletedSuccessfully)
                    continue;

                var process = await start;
                await process.DisposeAsync();
                if (!restoredAuthority && !token.IsCancellationRequested)
                {
                    var message = $"Cold restart diagnostics for {process.Uri}: {await process.ReadOutputTailAsync()}";
                    await Console.Out.WriteLineAsync(message.AsMemory(), token);
                }
            }
        }
    }

    private static async Task VerifyDataAsync(Uri endpoint, string[] keys, bool populated, CancellationToken token)
    {
        await using var reader = await ConnectAsync(endpoint, token);
        var cache = await reader.GetCacheAsync<string>("dynamic-balance", token);
        foreach (var key in keys)
        {
            var read = await cache.GetValueAsync(key, token);
            _ = await Assert.That(read.Found).IsEqualTo(populated);
            if (populated)
                _ = await Assert.That(read.Value).IsEqualTo(key + "-confirmed");
        }
    }

    private static async Task VerifyFreshOperationsAsync(Uri endpoint, int groups, string phase, CancellationToken token)
    {
        var keys = await DynamicTopologyProbe.ReadGroupKeysAsync(endpoint, groups, token);
        await using var client = await ConnectAsync(endpoint, token);
        var cache = await client.GetCacheAsync<string>("dynamic-balance", token);
        foreach (var key in keys.Values)
        {
            var fresh = "{" + key + "}-" + phase;
            await cache.SetAsync(fresh, "created", cancellationToken: token);
            _ = await Assert.That((await cache.GetValueAsync(fresh, token)).Value).IsEqualTo("created");
            await cache.SetAsync(fresh, "overwritten", cancellationToken: token);
            _ = await Assert.That((await cache.GetValueAsync(fresh, token)).Value).IsEqualTo("overwritten");
            _ = await Assert.That(await cache.RemoveAsync(fresh, token)).IsTrue();
            _ = await Assert.That((await cache.GetValueAsync(fresh, token)).Found).IsFalse();
        }
    }

    private static ValueTask<ISquirixClient> ConnectAsync(Uri endpoint, CancellationToken token) => SquirixClient.ConnectAsync(
        new SquirixClientOptions { ClusterRoutingEnabled = true, Endpoints = { endpoint } }, DynamicProcessTls.CreateClientOptions(), token);

    private static string[] CreateSampleKeys()
    {
        var keys = new string[16_384];
        var remaining = keys.Length;
        var attempt = 0;
        while (remaining > 0)
        {
            var key = string.Create(CultureInfo.InvariantCulture, $"balance{attempt}");
            attempt++;
            var bucket = (int)(RangePartitioner.Hash(key) >> 50);
            if (keys[bucket] != null)
                continue;

            keys[bucket] = key;
            remaining--;
        }

        return keys;
    }
}
