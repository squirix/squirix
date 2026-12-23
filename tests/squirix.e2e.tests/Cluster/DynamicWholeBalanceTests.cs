using System;
using System.Collections.Generic;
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
using Squirix.Transport.Wire.Primitives;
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

    /// <summary>Verifies balanced placement and direct reads after an operator admits a new member.</summary>
    /// <param name="replicas">Number of founding voters.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Explicit]
    [Arguments(3)]
    [Arguments(5)]
    [Timeout(55_000)]
    public Task OperatorExpandsFounders(int replicas, CancellationToken token) =>
        DynamicProcessTests.RunAsync(replicas, DynamicProcessTests.Scenario.OperatorExpansion, token);

    /// <summary>Every final workload key must stay inside its selected 64-bit interval.</summary>
    /// <param name="groups">Group count after admission.</param>
    [Test]
    [Arguments(4)]
    [Arguments(6)]
    public async Task FreshKeysCoverExpandedGroups(int groups)
    {
        var space = UInt128.One << 64;
        foreach (var prefix in new[] { "before-restart-", "after-restart-" })
            for (var i = 0; i < groups; i++)
            {
                var start = space * uint.CreateChecked(i) / uint.CreateChecked(groups);
                var end = space * uint.CreateChecked(i + 1) / uint.CreateChecked(groups);
                var key = DynamicTopologyProbe.FindRangeKey(prefix, start, end);
                _ = await Assert.That(key).IsNotNull();
                _ = await Assert.That(key!).StartsWith(prefix, StringComparison.Ordinal);
                var hash = RangePartitioner.Hash(key!);
                _ = await Assert.That(hash >= start && hash < end).IsTrue();
            }
    }

    internal static async Task VerifyOperatorAsync(string directory, Guid clusterId, DynamicProcessNode[] founders, CancellationToken token)
    {
        var initial = await DynamicTopologyProbe.ReadInitialMapAsync(founders[0].Uri, founders.Length, token);
        using var candidate = new DynamicProcessNode("operator-candidate");
        await File.WriteAllBytesAsync(Path.Join(directory, candidate.NodeId + ".pfx"), SharedClusterCertificates.GetNodePfx(candidate.NodeId), token);
        await using var joined = await candidate.JoinAsync(directory, clusterId, founders[^1], founders.Length, token);
        await RequestExpansionAsync(directory, clusterId, founders, candidate, token);
        var (_, hashesPerGroup, _, rangeCount, membership) = await DynamicTopologyProbe.WaitForBalancedRangesAsync(joined.Uri, initial, TimeSpan.FromSeconds(30), token);
        await VerifyCandidateAsync(membership, founders, candidate);
        var key = initial.ExpansionKey();
        var (ownerGroup, ownerEpoch, _) = await DynamicTopologyProbe.ReadOwnershipAsync(joined.Uri, key, 3, token);
        var (leaderEndpoint, leaderTerm) = await DynamicTopologyProbe.FindLeaderAsync(joined.Uri, key, ownerEpoch, null, token);
        await using var writer = await ConnectAsync(founders[0].Uri, token);
        var cache = await writer.GetCacheAsync<string>("expansion", token);
        await cache.SetAsync(key, "confirmed", cancellationToken: token);
        var direct = await DynamicLeaderNativeProbe.ReadFromLeaderAsync(leaderEndpoint, (ownerGroup, ownerEpoch), "expansion", key, token);
        _ = await Assert.That(direct).IsEqualTo((leaderTerm, true, "confirmed"));
        _ = await Assert.That(rangeCount).IsEqualTo(founders.Length * 2);
        _ = await Assert.That(hashesPerGroup).IsEqualTo(ulong.CreateChecked((UInt128.One << 64) / uint.CreateChecked(founders.Length + 1)));
    }

    internal static async Task RequestExpansionAsync(
        string directory, Guid clusterId, DynamicProcessNode[] founders, DynamicProcessNode candidate, CancellationToken token, string? replaceInGroup = null)
    {
        var path = Path.Join(directory, candidate.NodeId, "range-data", "cluster-join-request");
        var admission = JsonNode.Parse(await File.ReadAllBytesAsync(path, token))!.AsObject();
        _ = await Assert.That(admission["ClusterId"]!.GetValue<Guid>()).IsEqualTo(clusterId);
        _ = await Assert.That(admission["Node"]!["NodeId"]!.GetValue<string>()).IsEqualTo(candidate.NodeId);
        var voters = new JsonArray(candidate.NodeId);
        for (var i = 1; i < founders.Length; i++)
        {
            JsonNode voter = founders[i].NodeId;
            voters.Add(voter);
        }

        var request = new JsonObject
        {
            ["ClusterId"] = clusterId,
            ["OperationId"] = Guid.NewGuid(),
            ["AdmissionId"] = admission["OperationId"]!.DeepClone(),
            ["Incarnation"] = admission["Node"]!["Incarnation"]!.DeepClone(),
            ["Candidate"] = candidate.NodeId,
            ["Voters"] = voters,
            ["Host"] = candidate.NodeId,
            ["Domain"] = candidate.NodeId,
            ["ReplicaLimit"] = 64,
            ["LeaderLimit"] = 32,
            ["Capacity"] = DynamicProcessTests.Resources(8L << 30, 64L << 30, 8 * TimeSpan.TicksPerSecond, 1L << 30, 100000),
            ["Reserved"] = DynamicProcessTests.Resources(0, 0, 0, 0, 0),
            ["PerReplica"] = DynamicProcessTests.Resources(64L << 20, 512L << 20, 1000000, 8L << 20, 1000),
            ["DiskBytesPerSecond"] = 100000000,
            ["ReservedDiskBytesPerSecond"] = 0,
            ["ControlP99Ticks"] = 100000,
            ["ControlRequestsPerSecond"] = 1000,
        };
        if (replaceInGroup != null)
        {
            request["Replacement"] = new JsonObject
            {
                ["OperationId"] = Guid.NewGuid(),
                ["GroupId"] = Guid.ParseExact(replaceInGroup, "N"),
                ["ReplacedNodeId"] = founders[^1].NodeId,
            };
        }

        var file = Path.Join(directory, "expansion.json");
        await File.WriteAllTextAsync(file + ".tmp", request.ToJsonString(), token);
        File.Move(file + ".tmp", file);
    }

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
        await RequestExpansionAsync(directory, clusterId, cluster.Nodes, candidate, token);
        var (revision, smallest, moved, ranges, voters) = await DynamicTopologyProbe.WaitForBalancedRangesAsync(joined.Uri, initial, TimeSpan.FromMinutes(150), token);
        await VerifyCandidateAsync(voters, cluster.Nodes, candidate);
        var space = UInt128.One << 64;
        var minimum = ulong.CreateChecked(space / uint.CreateChecked(replicas + 1));
        var remainder = space % uint.CreateChecked(replicas + 1);
        _ = await Assert.That(smallest).IsEqualTo(minimum);
        _ = await Assert.That(moved).IsGreaterThanOrEqualTo(minimum);
        _ = await Assert.That(moved).IsLessThanOrEqualTo(minimum + (remainder == 0 ? 0UL : 1UL));
        _ = await Assert.That(ranges).IsLessThanOrEqualTo(2 * replicas);
        DynamicProcessNode[] nodes = [.. cluster.Nodes, candidate];
        ServerProcess[] processes = [.. cluster.Processes, joined];
        var authority = await VerifyLiveAuthorityAsync(nodes, processes, initial, revision, token);
        _ = await Assert.That(JsonNode.DeepEquals(authority["voters"], voters)).IsTrue();
        _ = await Assert.That(authority["movedHashes"]!.GetValue<string>()).IsEqualTo(moved.ToString(CultureInfo.InvariantCulture));
        _ = await Assert.That(authority["ownership"]!.AsArray().Count).IsEqualTo(ranges);
        await VerifyDataAsync(joined.Uri, keys, populated, token);
        var freshKeys = await VerifyFreshOperationsAsync(joined.Uri, replicas + 1, "before-restart", token);
        var recovered = await VerifyColdRestartAsync((directory, clusterId, nodes, processes), initial, authority, freshKeys, keys, populated, token);
        var summary = new JsonObject
        {
            ["replicas"] = replicas,
            ["workload"] = populated ? "populated" : "empty",
            ["confirmedKeys"] = populated ? keys.Length : 0,
            ["groups"] = replicas + 1,
            ["voters"] = voters,
            ["revision"] = authority["revision"]!.GetValue<ulong>(),
            ["hashesPerGroup"] = smallest.ToString(CultureInfo.InvariantCulture),
            ["movedHashes"] = moved.ToString(CultureInfo.InvariantCulture),
            ["ranges"] = ranges,
            ["authority"] = authority,
            ["freshKeys"] = freshKeys,
            ["restart"] = recovered,
            ["seconds"] = Stopwatch.GetElapsedTime(started).TotalSeconds,
        };
        var results = Environment.GetEnvironmentVariable("SQUIRIX_DYNAMIC_TEST_RESULTS") ?? directory;
        _ = Directory.CreateDirectory(results);
        var name = string.Create(CultureInfo.InvariantCulture, $"rf{replicas}-{(populated ? "populated" : "empty")}-whole-balance.json");
        await File.WriteAllTextAsync(Path.Join(results, name), summary.ToJsonString(), token);
    }

    private static async Task VerifyCandidateAsync(JsonObject membership, DynamicProcessNode[] founders, DynamicProcessNode candidate)
    {
        var expected = new HashSet<string>(StringComparer.Ordinal) { candidate.NodeId };
        for (var i = 1; i < founders.Length; i++)
            _ = expected.Add(founders[i].NodeId);

        var assigned = 0;
        foreach (var group in membership)
        {
            var members = new HashSet<string>(StringComparer.Ordinal);
            foreach (var voter in group.Value!.AsArray())
                _ = members.Add(voter!.GetValue<string>());
            if (!members.Contains(candidate.NodeId))
                continue;
            _ = await Assert.That(expected.SetEquals(members)).IsTrue();
            assigned++;
        }

        _ = await Assert.That(assigned).IsEqualTo(1);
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
        JsonObject deletedKeys,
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
            var freshKeys = await VerifyFreshOperationsAsync(cluster.Nodes[^1].Uri, starts.Length, "after-restart", token, deletedKeys);
            return new JsonObject
            {
                ["seedless"] = true,
                ["startedNodes"] = starts.Length,
                ["readbackKeys"] = keys.Length,
                ["verifiedDeletions"] = deletedKeys.Count,
                ["authority"] = restored,
                ["freshOperationsGroups"] = freshKeys.Count,
                ["freshKeys"] = freshKeys,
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

    private static async Task<JsonObject> VerifyFreshOperationsAsync(Uri endpoint, int groups, string phase, CancellationToken token, JsonObject? deletedKeys = null)
    {
        var keys = await DynamicTopologyProbe.ReadGroupKeysAsync(endpoint, groups, token, prefix: phase + "-");
        var verified = new JsonObject();
        await using var client = await ConnectAsync(endpoint, token);
        var cache = await client.GetCacheAsync<string>("dynamic-balance", token);
        foreach (var (group, fresh) in keys)
        {
            if (deletedKeys != null)
            {
                var deleted = deletedKeys[group]!.GetValue<string>();
                _ = await Assert.That((await cache.GetValueAsync(deleted, token)).Found).IsFalse()
                    .Because($"Key {deleted} in group {group} must remain deleted after cold recovery.");
            }

            var (ownerGroup, _, _) = await DynamicTopologyProbe.ReadOwnershipAsync(endpoint, fresh, 0, token);
            _ = await Assert.That(ownerGroup).IsEqualTo(group);
            await cache.SetAsync(fresh, "created", cancellationToken: token);
            _ = await Assert.That((await cache.GetValueAsync(fresh, token)).Value).IsEqualTo("created");
            await cache.SetAsync(fresh, "overwritten", cancellationToken: token);
            _ = await Assert.That((await cache.GetValueAsync(fresh, token)).Value).IsEqualTo("overwritten");
            _ = await Assert.That(await cache.RemoveAsync(fresh, token)).IsTrue();
            _ = await Assert.That((await cache.GetValueAsync(fresh, token)).Found).IsFalse();
            verified.Add(group, fresh);
        }

        _ = await Assert.That(verified.Count).IsEqualTo(groups);
        return verified;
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
            var bucket = int.CreateChecked(RangePartitioner.Hash(key) >> 50);
            if (keys[bucket] != null)
                continue;

            keys[bucket] = key;
            remaining--;
        }

        return keys;
    }
}
