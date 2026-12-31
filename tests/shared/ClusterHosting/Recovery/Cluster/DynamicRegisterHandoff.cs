extern alias Sdk;

using System;
using System.ComponentModel;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Sdk::Squirix.Client;
using Squirix.RegisterTestKit;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Mtls;
using Squirix.Server.TestKit.Networking;
using Squirix.Testing.ClusterHosting.Fixtures;
using Squirix.Testing.ClusterHosting.Fixtures.ProcessHosting;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using CacheSdk = Sdk::Squirix;

namespace Squirix.Testing.ClusterHosting.Cluster;

/// <summary>Records independent SDK calls while one range moves and its target leader exits.</summary>
internal static class DynamicRegisterHandoff
{
    private static readonly string Deleted = RangeProcessKeys.Moving("register-deleted");
    private static readonly string Moving = RangeProcessKeys.Moving("register");
    private static readonly string Stationary = RangeProcessKeys.Retained("register-stationary");

    internal static async Task RunAsync(
        string directory,
        Guid clusterId,
        DynamicProcessNode[] nodes,
        ServerProcess[] processes,
        DynamicProcessTiming stages,
        CancellationToken token)
    {
        stages.Begin("prepare register workload");
        var options = new SquirixClientOptions { Endpoints = { nodes[0].Uri } };
        await using var writer = await SquirixClient.ConnectAsync(options, DynamicProcessTls.CreateClientOptions(), token);
        await using var reader = await SquirixClient.ConnectAsync(options, DynamicProcessTls.CreateClientOptions(), token);
        var (writeCache, readCache, versioned, scan, atomic) = await PrepareClientsAsync(writer, reader, token);
        var workload = RegisterWorkload.Capture(writeCache, readCache, [Moving, Stationary]);
        var prefix = ResultPrefix(directory, processes.Length);
        var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(token);
        var workloadStarted = Stopwatch.GetTimestamp();
        var running = workload.RunUntilAsync(done.Task, 4, stop.Token);
        Exception? failure = null;
        try
        {
            await WaitForProgressAsync(workload.History, 0, token);
            var knownHealthy = Stopwatch.GetTimestamp();
            using var candidate = new DynamicProcessNode("history-candidate", observeHandoff: true) { ObserveRegister = true };
            await File.WriteAllBytesAsync(Path.Join(directory, candidate.NodeId + ".pfx"), SharedClusterCertificates.GetNodePfx(candidate.NodeId), token);
            var (initialGroup, initialEpoch, _) = await DynamicTopologyProbe.ReadOwnershipAsync(nodes[0].Uri, Moving, 1, token);
            var (stationaryGroup, stationaryEpoch, _) = await DynamicTopologyProbe.ReadOwnershipAsync(nodes[0].Uri, Stationary, 1, token);
            stages.Begin("join candidate");
            var joinAt = Stopwatch.GetTimestamp();
            await using var joined = await candidate.JoinAsync(directory, clusterId, nodes[^1], processes.Length, token);
            stages.Begin("expand and transfer range");
            await DynamicDeployment.RequestExpansionAsync(directory, clusterId, nodes, candidate, token);
            var (surviving, targetGroup, targetEpoch, timing) = await ReplayTargetExitAsync(
                (joined, processes), (initialGroup, initialEpoch), prefix, workload.History, versioned, stages, token);
            stages.Begin("verify routes and history after failover");
            await VerifyAfterExitAsync((writer, reader), scan, prefix, (joined, processes), token);
            await VerifyStationaryProgressAsync(surviving, stationaryGroup, stationaryEpoch, workload.History, knownHealthy, token);
            _ = done.TrySetResult();
            await running;
            await RegisterHistoryFile.SaveAsync(prefix + ".before-restart.history.json", workload.History, token, false);
            await DynamicHandoffTiming.SaveAsync(
                prefix, workload.History, (workloadStarted, joinAt, timing.Cutover, timing.Fault, timing.Exited, timing.Recovered), (Moving, Stationary), token);
            stages.Begin("cold restart and verify history");
            await VerifyRestartAsync(
                (directory, clusterId, [.. nodes, candidate], [.. processes, joined]),
                initialGroup,
                (Moving: (targetGroup, targetEpoch), Stationary: (stationaryGroup, stationaryEpoch + 1)),
                (Writer: writeCache, Reader: readCache, workload.History),
                (versioned, atomic),
                prefix,
                token);
        }
        catch (Exception error)
        {
            failure = error;
            await stop.CancelAsync();
            throw;
        }
        finally
        {
            _ = done.TrySetResult();
            await RegisterHistoryFile.SaveAfterAsync(running, failure, (prefix + ".history.json", workload.History));
        }

        await VerifyRecordedHistoryAsync(workload.History, prefix, token);
    }

    private static async Task CaptureFailureAsync((ServerProcess Joined, ServerProcess[] Originals) cluster, string prefix, string phase, Exception failure)
    {
        // Capture the roles and handoff phases before the normal fixture cleanup discards the child output.
        var failedAt = Stopwatch.GetTimestamp();
        TestContext.GetRequiredCurrent().Output.WriteLine($"Register handoff failed phase={phase} timestamp={failedAt} frequency={Stopwatch.Frequency}");
        using var budget = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        ServerProcess[] processes = [.. cluster.Originals, cluster.Joined];
        Array.ForEach(processes, static process => _ = process.CaptureFailure());
        try
        {
            var stopping = new Task[processes.Length];
            for (var index = 0; index < processes.Length; index++)
                stopping[index] = processes[index].StopAsync(budget.Token);

            await Task.WhenAll(stopping);
            for (var index = 0; index < processes.Length; index++)
            {
                var output = await processes[index].ReadOutputTailAsync(true).WaitAsync(budget.Token);
                var path = string.Create(CultureInfo.InvariantCulture, $"{prefix}.{phase}-node-{index}.log");
                await File.WriteAllTextAsync(path, $"{processes[index].Uri} failedAt={failedAt} frequency={Stopwatch.Frequency}{output}", budget.Token);
            }
        }
        catch (Exception error) when (error is IOException or UnauthorizedAccessException or InvalidOperationException or Win32Exception or OperationCanceledException)
        {
            failure.Data["HandoffDiagnosticsFailure"] = error;
        }
    }

    private static ServerProcess FindSurvivor(ServerProcess[] processes, Uri victim) => processes[0].Uri == victim ? processes[1] : processes[0];

    private static async Task<(Uri Observer, (string GroupId, ulong Epoch, string[] Voters) Ownership)> ObserveCutoverAsync(
        (ServerProcess Joined, ServerProcess[] Originals) cluster,
        ulong epoch,
        string prefix,
        CancellationToken token)
    {
        try
        {
            return await DynamicTopologyProbe.ObserveCutoverAsync(cluster.Joined.Uri, cluster.Originals[0].Uri, Moving, epoch, token);
        }
        catch (TimeoutException failure)
        {
            await CaptureFailureAsync(cluster, prefix, "cutover", failure);
            throw;
        }
    }

    private static async Task<(CacheSdk.ICache<long> Write, CacheSdk.ICache<long> Read, VersionedHandoff Versioned, ScanHandoff Scan, AtomicRemoveHandoff Atomic)> PrepareClientsAsync(
        ISquirixClient writer,
        ISquirixClient reader,
        CancellationToken token)
    {
        var writeCache = await writer.GetCacheAsync<long>("dynamic-history", token);
        var readCache = await reader.GetCacheAsync<long>("dynamic-history", token);
        var versioned = await VersionedHandoff.CreateAsync(writer, Moving, token);
        var scan = await ScanHandoff.CreateAsync(writer, (Moving, Stationary), token);
        var atomic = await AtomicRemoveHandoff.VerifyAsync(writer, reader, Moving, token);
        var batch = await reader.GetCacheAsync<long>("handoff-reads", token);
        var mutations = await writer.GetCacheAsync<long>("handoff-reads", token);
        await mutations.SetAsync(Moving, 10, cancellationToken: token);
        await mutations.SetAsync(Deleted, 11, cancellationToken: token);
        await VerifyFreshBatchAsync(batch, false, token);
        return (writeCache, readCache, versioned, scan, atomic);
    }

    private static async Task<(Uri Endpoint, string Group, ulong Epoch, (long Cutover, long Fault, long Exited, long Recovered) Timing)> ReplayTargetExitAsync(
        (ServerProcess Joined, ServerProcess[] Originals) cluster,
        (string GroupId, ulong Epoch) initial,
        string prefix,
        RegisterHistory history,
        VersionedHandoff versioned,
        DynamicProcessTiming stages,
        CancellationToken token)
    {
        var (observer, (targetGroup, targetEpoch, voters)) = await ObserveCutoverAsync(cluster, initial.Epoch + 2, prefix, token);
        var cutoverAt = Stopwatch.GetTimestamp();
        _ = await Assert.That(targetEpoch).IsEqualTo(initial.Epoch + 2);
        _ = await Assert.That(targetGroup).IsNotEqualTo(initial.GroupId);
        _ = await Assert.That(voters.Length).IsEqualTo(cluster.Originals.Length);
        _ = await Assert.That(Array.IndexOf(voters, "history-candidate")).IsGreaterThanOrEqualTo(0);

        stages.Begin("confirm writes after cutover");
        await WaitForProgressAsync(history, cutoverAt, token);
        var (victim, victimTerm) = await DynamicTopologyProbe.FindLeaderAsync(observer, Moving, targetEpoch, null, token);
        var failed = victim == cluster.Joined.Uri ? cluster.Joined : DynamicDeployment.FindProcess(cluster.Originals, victim);
        stages.Begin("stop target leader");
        var faultAt = Stopwatch.GetTimestamp();
        await failed.StopAsync(token);
        var exitedAt = Stopwatch.GetTimestamp();
        stages.Begin("elect replacement leader");
        var survivor = FindSurvivor(cluster.Originals, victim);
        var (promoted, promotedTerm) = await DynamicTopologyProbe.FindLeaderAsync(survivor.Uri, Moving, targetEpoch, victim, token);
        _ = await Assert.That(promotedTerm).IsGreaterThan(victimTerm);
        var recoveredAt = Stopwatch.GetTimestamp();
        await versioned.VerifyUnchangedAsync(token);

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
            ["joinedEndpoint"] = cluster.Joined.Uri.AbsoluteUri,
            ["joinedWasVictim"] = victim == cluster.Joined.Uri,
            ["cutoverAt"] = cutoverAt,
            ["faultAt"] = faultAt,
            ["exitedAt"] = exitedAt,
            ["victim"] = victim.AbsoluteUri,
            ["victimTerm"] = victimTerm,
            ["recoveredAt"] = recoveredAt,
            ["promoted"] = promoted.AbsoluteUri,
            ["promotedTerm"] = promotedTerm,
        };
        await File.WriteAllTextAsync(prefix + ".fault.json", events.ToJsonString(), token);
        return (survivor.Uri, targetGroup, targetEpoch, (cutoverAt, faultAt, exitedAt, recoveredAt));
    }

    private static async Task<Exception?> ReportNodeAsync(Task<ServerProcess> start, string prefix, bool observe, CancellationToken token)
    {
        if (!start.IsCompletedSuccessfully)
            return null;

        var process = await start;
        try
        {
            if (observe)
            {
                _ = process.CaptureFailure();
                var view = await DynamicTopologyProbe.Diagnostics.ReadObservationAsync(process.Uri, Stationary, token);
                await TestContext.GetRequiredCurrent().OutputWriter.WriteLineAsync($"{process.Uri} {view}".AsMemory(), token);
                return null;
            }

            await process.StopAsync(token);
            var output = await process.ReadOutputTailAsync(true).WaitAsync(token);
            await File.WriteAllTextAsync($"{prefix}.restart-{process.Uri.Port}.log", output, token);
            return null;
        }
        catch (Exception error)
        {
            return error;
        }
    }

    private static async Task ReportRestartFailureAsync(Task<ServerProcess>[] starting, string prefix, Exception failure)
    {
        using var budget = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var observers = Array.ConvertAll(starting, start => ReportNodeAsync(start, prefix, true, budget.Token));
        var observations = await Task.WhenAll(observers);
        var reports = Array.ConvertAll(starting, start => ReportNodeAsync(start, prefix, false, budget.Token));
        var errors = await Task.WhenAll(reports);
        for (var index = 0; index < starting.Length; index++)
        {
            if ((errors[index] ?? observations[index]) is { } error)
                failure.Data[$"restart-node-{index}"] = error;
        }
    }

    private static string ResultPrefix(string directory, int replicas)
    {
        var results = Environment.GetEnvironmentVariable("SQUIRIX_DYNAMIC_TEST_RESULTS") ?? directory;
        _ = Directory.CreateDirectory(results);
        return Path.Join(results, replicas.ToString(CultureInfo.InvariantCulture) + "-replicas-handoff");
    }

    private static async Task VerifyAfterExitAsync(
        (ISquirixClient Writer, ISquirixClient Reader) clients,
        ScanHandoff scan,
        string prefix,
        (ServerProcess Joined, ServerProcess[] Originals) cluster,
        CancellationToken token)
    {
        var (writer, reader) = clients;
        var batch = await reader.GetCacheAsync<long>("handoff-reads", token);
        var mutations = await writer.GetCacheAsync<long>("handoff-reads", token);
        var writeStart = Stopwatch.GetTimestamp();
        await mutations.SetAsync(Moving, 12, cancellationToken: token);
        var writeAck = Stopwatch.GetTimestamp();
        _ = await Assert.That(await mutations.RemoveAsync(Deleted, token)).IsTrue();
        var deleteAck = Stopwatch.GetTimestamp();
        var readStart = Stopwatch.GetTimestamp();
        try
        {
            await VerifyFreshBatchAsync(batch, true, token);
        }
        catch (Exception error)
        {
            await CaptureFailureAsync(cluster, prefix, "after-exit", error);
            throw;
        }

        var trace = new JsonObject
        {
            ["movingKey"] = Moving,
            ["cache"] = "handoff-reads",
            ["writeStart"] = writeStart,
            ["writeAck"] = writeAck,
            ["deleteAck"] = deleteAck,
            ["getManyStart"] = readStart,
            ["verifiedAt"] = Stopwatch.GetTimestamp(),
            ["timestampFrequency"] = Stopwatch.Frequency,
            ["keys"] = new JsonArray(Moving, Deleted, Moving),
            ["verifiedValues"] = new JsonArray(12, null, 12),
        };
        await File.WriteAllTextAsync(prefix + ".get-many.json", trace.ToJsonString(), token);
        await scan.VerifyStaleAsync(token);
    }

    private static async Task VerifyFreshBatchAsync(CacheSdk.ICache<long> reader, bool changed, CancellationToken token)
    {
        var started = Stopwatch.GetTimestamp();
        var results = await reader.GetManyAsync([Moving, Deleted, Moving], token);
        var finished = Stopwatch.GetTimestamp();
        _ = await Assert.That(results.Count).IsEqualTo(3);
        foreach (var item in results)
        {
            var reason = item.Succeeded ? "Every handoff read must succeed." : HandoffBatchDiagnostics.Describe(results, changed, started, finished).ToJsonString();
            _ = await Assert.That(item.Succeeded).IsTrue().Because(reason);
        }

        var expected = changed ? 12L : 10L;
        _ = await Assert.That((results[0].Result.Found, results[0].Result.Value)).IsEqualTo((true, expected));
        _ = await Assert.That((results[2].Result.Found, results[2].Result.Value)).IsEqualTo((true, expected));
        _ = await Assert.That(results[1].Result.Found).IsEqualTo(!changed);
        if (!changed)
            _ = await Assert.That(results[1].Result.Value).IsEqualTo(11L);
    }

    private static async Task VerifyRecordedHistoryAsync(RegisterHistory history, string prefix, CancellationToken token)
    {
        _ = await Assert.That(await RegisterHistoryFile.CheckAsync(prefix + ".before-restart.history.json", token)).IsEmpty();
        _ = await Assert.That(await history.VerifyAsync(token)).IsEmpty();
        _ = await Assert.That(await RegisterHistoryFile.CheckAsync(prefix + ".history.json", token)).IsEmpty();
    }

    private static async Task VerifyRestartAsync(
        (string Directory, Guid ClusterId, DynamicProcessNode[] Nodes, ServerProcess[] Processes) cluster,
        string sourceGroup,
        ((string Group, ulong Epoch) Moving, (string Group, ulong Epoch) Stationary) placements,
        (CacheSdk.ICache<long> Writer, CacheSdk.ICache<long> Reader, RegisterHistory History) registers,
        (VersionedHandoff Versioned, AtomicRemoveHandoff Atomic) checks,
        string prefix,
        CancellationToken token)
    {
        var stoppingAt = Stopwatch.GetTimestamp();
        var stops = new Task[cluster.Processes.Length];
        for (var i = 0; i < stops.Length; i++)
            stops[i] = cluster.Processes[i].StopAsync(token);

        await Task.WhenAll(stops);
        var recovery = checks.Atomic.BeginRecovery();
        var stoppedAt = Stopwatch.GetTimestamp();
        await DynamicHandoffProgress.SaveAsync(prefix, cluster.Processes, sourceGroup, placements.Moving.Group, token);
        var startingAt = Stopwatch.GetTimestamp();
        var starting = new Task<ServerProcess>[cluster.Nodes.Length];
        for (var i = 0; i < starting.Length; i++)
            starting[i] = cluster.Nodes[i].StartAsync(cluster.Directory, cluster.ClusterId, null, starting.Length - 1, token);

        try
        {
            var restored = await Task.WhenAll(starting);
            var startedAt = Stopwatch.GetTimestamp();
            await VerifyRestartedKeyAsync((Moving, placements.Moving), restored[^1].Uri, registers, token);
            await VerifyRestartedKeyAsync((Stationary, placements.Stationary), restored[^1].Uri, registers, token);
            await checks.Versioned.VerifyAfterRestartAsync(token);
            await checks.Versioned.VerifyBatchAfterMoveAsync(Stationary, token);
            await checks.Atomic.VerifyAbsentAsync(token);
            await checks.Atomic.SaveWitnessAsync(prefix, recovery, token);
            var report = new JsonObject
            {
                ["ticksPerSecond"] = Stopwatch.Frequency,
                ["stoppingAt"] = stoppingAt,
                ["stoppedAt"] = stoppedAt,
                ["startingAt"] = startingAt,
                ["startedAt"] = startedAt,
                ["verifiedAt"] = Stopwatch.GetTimestamp(),
                ["startedNodes"] = restored.Length,
                ["seedless"] = true,
                ["movingGroup"] = placements.Moving.Group,
                ["movingEpoch"] = placements.Moving.Epoch,
                ["stationaryGroup"] = placements.Stationary.Group,
                ["stationaryEpoch"] = placements.Stationary.Epoch,
            };
            await File.WriteAllTextAsync(prefix + ".restart.json", report.ToJsonString(), token);
        }
        catch (Exception failure) when (!token.IsCancellationRequested)
        {
            await ReportRestartFailureAsync(starting, prefix, failure);

            throw;
        }
        finally
        {
            await DynamicProcessNode.DisposeStartedAsync(starting);
        }

        var volumes = Array.ConvertAll(cluster.Nodes, node => Path.Join(cluster.Directory, node.NodeId));
        await RegisterEffects.VerifyAsync(prefix + ".effects.json", volumes, registers.History, token);
    }

    private static async Task VerifyRestartedKeyAsync(
        (string Key, (string Group, ulong Epoch) Placement) register,
        Uri candidate,
        (CacheSdk.ICache<long> Writer, CacheSdk.ICache<long> Reader, RegisterHistory History) client,
        CancellationToken token)
    {
        var (group, epoch, _) = await DynamicTopologyProbe.ReadOwnershipAsync(candidate, register.Key, register.Placement.Epoch, token);
        _ = await Assert.That((group, epoch)).IsEqualTo(register.Placement);
        var recovered = await Eventually.SucceedsAsync(
            (Cache: client.Reader, register.Key, client.History),
            static (state, stopping) => state.History.ReadRegisterAsync(state.Cache, state.Key, stopping),
            TimeSpan.FromSeconds(20),
            [],
            token);
        _ = await Assert.That(recovered.Found).IsTrue();

        const long newValue = 1_000_000;
        await client.History.WriteRegisterAsync(client.Writer, register.Key, newValue, token);
        var fresh = await client.History.ReadRegisterAsync(client.Reader, register.Key, token);
        _ = await Assert.That((fresh.Found, fresh.Value)).IsEqualTo((true, newValue));
    }

    private static async Task VerifyStationaryProgressAsync(
        Uri surviving,
        string stationaryGroup,
        ulong stationaryEpoch,
        RegisterHistory history,
        long knownHealthy,
        CancellationToken token)
    {
        var (currentGroup, currentEpoch, _) = await DynamicTopologyProbe.ReadOwnershipAsync(surviving, Stationary, stationaryEpoch + 1, token);
        _ = await Assert.That((currentGroup, currentEpoch)).IsEqualTo((stationaryGroup, stationaryEpoch + 1));
        _ = await Assert.That(history.HasAcknowledgedWriteSince(Stationary, knownHealthy)).IsTrue();
        await WaitForProgressAsync(history, Stopwatch.GetTimestamp(), token);
    }

    private static async Task WaitForProgressAsync(RegisterHistory history, long since, CancellationToken token)
    {
        try
        {
            await (History: history, Since: since).WaitUntilAsync(
                static state => state.History.HasAcknowledgedWriteSince(Moving, state.Since) && state.History.HasAcknowledgedWriteSince(Stationary, state.Since) &&
                                state.History.HasSuccessfulReadSince(Moving, state.Since) && state.History.HasSuccessfulReadSince(Stationary, state.Since),
                TimeSpan.FromSeconds(22),
                TimeProvider.System,
                token);
        }
        catch (TimeoutException error)
        {
            var (writes, reads) = history.StartedAfter(since);
            throw new TimeoutException(
                $"Register progress since={since} writes={writes} reads={reads} " +
                $"movingWrite={history.HasAcknowledgedWriteSince(Moving, since)} movingRead={history.HasSuccessfulReadSince(Moving, since)} " +
                $"stationaryWrite={history.HasAcknowledgedWriteSince(Stationary, since)} stationaryRead={history.HasSuccessfulReadSince(Stationary, since)}",
                error);
        }
    }
}
