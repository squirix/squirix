using System;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Client;
using Squirix.E2ETests.Fixtures;
using Squirix.E2ETests.Fixtures.ProcessHosting;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Mtls;
using Squirix.Server.TestKit.Networking;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;

namespace Squirix.E2ETests.Cluster;

/// <summary>Records independent SDK calls while one slot moves and its target leader exits.</summary>
internal static class DynamicRegisterHandoff
{
    private const string Moving = "{process4193}register";
    private const string Stationary = "{dynamic-join-stationary}register";

    internal static async Task RunAsync(
        string directory, Guid clusterId, (DynamicProcessNode Inspection, DynamicProcessNode Seed) nodes, ServerProcess[] processes, CancellationToken token)
    {
        var options = new SquirixClientOptions { ClusterRoutingEnabled = true };
        options.Endpoints.Add(nodes.Inspection.Uri);
        await using var writer = await SquirixClient.ConnectAsync(options, LoopbackHttp.CreateTlsOptions(), token);
        await using var reader = await SquirixClient.ConnectAsync(options, LoopbackHttp.CreateTlsOptions(), token);
        var writeCache = await writer.GetCacheAsync<long>("dynamic-history", token);
        var readCache = await reader.GetCacheAsync<long>("dynamic-history", token);
        var workload = new RegisterWorkload(writeCache, readCache, [Moving, Stationary]) { Pace = TimeSpan.FromMilliseconds(100) };
        var prefix = ResultPrefix(directory, processes.Length);
        var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(token);
        var running = workload.RunUntilAsync(done.Task, 4, stop.Token);
        var failed = false;
        try
        {
            await WaitForProgressAsync(workload.History, 0, token);
            var knownHealthy = Stopwatch.GetTimestamp();
            using var candidate = new DynamicProcessNode("history-candidate");
            await File.WriteAllBytesAsync(Path.Join(directory, candidate.NodeId + ".pfx"), SharedClusterCertificates.GetNodePfx(candidate.NodeId), token);
            var (initialGroup, initialEpoch, _) = await DynamicTopologyProbe.ReadOwnershipAsync(nodes.Inspection.Uri, Moving, 1, token);
            var (stationaryGroup, stationaryEpoch, _) = await DynamicTopologyProbe.ReadOwnershipAsync(nodes.Inspection.Uri, Stationary, 1, token);
            await using var joined = await candidate.JoinAsync(directory, clusterId, nodes.Seed, processes.Length, token);
            var surviving = await ReplayTargetExitAsync((joined, processes), (initialGroup, initialEpoch), prefix, token);
            var (currentGroup, currentEpoch, _) = await DynamicTopologyProbe.ReadOwnershipAsync(surviving, Stationary, stationaryEpoch, token);
            _ = await Assert.That((currentGroup, currentEpoch)).IsEqualTo((stationaryGroup, stationaryEpoch));
            _ = await Assert.That(workload.History.HasAcknowledgedWriteSince(Stationary, knownHealthy)).IsTrue();
            await WaitForProgressAsync(workload.History, Stopwatch.GetTimestamp(), token);
            _ = done.TrySetResult();
            await running;
        }
        catch
        {
            failed = true;
            await stop.CancelAsync();
            throw;
        }
        finally
        {
            _ = done.TrySetResult();
            await RegisterHistoryFile.SaveAfterAsync(running, failed, (prefix + ".history.json", workload.History));
        }

        _ = await Assert.That(workload.History.Check(token)).IsEmpty();
        _ = await Assert.That(await RegisterHistoryFile.CheckAsync(prefix + ".history.json", token)).IsEmpty();
    }

    private static async Task<Uri> ReplayTargetExitAsync(
        (ServerProcess Joined, ServerProcess[] Originals) cluster, (string GroupId, ulong Epoch) initial, string prefix, CancellationToken token)
    {
        var (targetGroup, targetEpoch, voters) = await DynamicTopologyProbe.ReadOwnershipAsync(cluster.Joined.Uri, Moving, initial.Epoch + 1, token);
        _ = await Assert.That(targetGroup).IsNotEqualTo(initial.GroupId);
        _ = await Assert.That(voters.Length).IsEqualTo(cluster.Originals.Length);
        _ = await Assert.That(Array.IndexOf(voters, "history-candidate")).IsGreaterThanOrEqualTo(0);

        var (victim, victimTerm) = await DynamicTopologyProbe.FindLeaderAsync(cluster.Joined.Uri, Moving, targetEpoch, null, token);
        var failed = cluster.Joined.Uri == victim ? cluster.Joined : FindProcess(cluster.Originals, victim);
        var faultAt = Stopwatch.GetTimestamp();
        await failed.StopAsync(token);
        var survivor = FindSurvivor(cluster.Originals, victim);
        var (promoted, promotedTerm) = await DynamicTopologyProbe.FindLeaderAsync(survivor.Uri, Moving, targetEpoch, victim, token);
        _ = await Assert.That(promotedTerm).IsGreaterThan(victimTerm);

        var voterIds = new JsonArray();
        foreach (var voter in voters)
        {
            JsonNode? entry = JsonValue.Create(voter);
            voterIds.Add(entry);
        }

        var events = new JsonObject
        {
            ["movingKey"] = Moving,
            ["stationaryKey"] = Stationary,
            ["sourceGroup"] = initial.GroupId,
            ["sourceEpoch"] = initial.Epoch,
            ["targetGroup"] = targetGroup,
            ["targetEpoch"] = targetEpoch,
            ["voters"] = voterIds,
            ["faultAt"] = faultAt,
            ["victim"] = victim.AbsoluteUri,
            ["victimTerm"] = victimTerm,
            ["recoveredAt"] = Stopwatch.GetTimestamp(),
            ["promoted"] = promoted.AbsoluteUri,
            ["promotedTerm"] = promotedTerm,
        };
        await File.WriteAllTextAsync(prefix + ".fault.json", events.ToJsonString(), token);
        return survivor.Uri;
    }

    private static string ResultPrefix(string directory, int replicas)
    {
        var results = Environment.GetEnvironmentVariable("SQUIRIX_DYNAMIC_TEST_RESULTS") ?? directory;
        _ = Directory.CreateDirectory(results);
        return Path.Join(results, replicas.ToString(CultureInfo.InvariantCulture) + "-replicas-handoff");
    }

    private static ServerProcess FindProcess(ServerProcess[] processes, Uri endpoint)
    {
        foreach (var process in processes)
        {
            if (process.Uri == endpoint)
                return process;
        }

        throw new InvalidOperationException("The public topology named a leader outside the started process fixture.");
    }

    private static ServerProcess FindSurvivor(ServerProcess[] processes, Uri victim) =>
        processes[0].Uri == victim ? processes[1] : processes[0];

    private static Task WaitForProgressAsync(RegisterHistory history, long since, CancellationToken token) =>
        (History: history, Since: since).WaitUntilAsync(
            static state => state.History.HasAcknowledgedWriteSince(Moving, state.Since) &&
                            state.History.HasAcknowledgedWriteSince(Stationary, state.Since) &&
                            state.History.HasSuccessfulReadSince(Moving, state.Since) &&
                            state.History.HasSuccessfulReadSince(Stationary, state.Since),
            TimeSpan.FromSeconds(22),
            TimeProvider.System,
            token);
}
