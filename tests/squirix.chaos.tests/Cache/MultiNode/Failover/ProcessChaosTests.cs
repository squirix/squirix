extern alias Sdk;

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Sdk::Squirix;
using Sdk::Squirix.Client;
using Sdk::Squirix.Transport;
using Squirix.RegisterTestKit;
using Squirix.Server.TestKit.Hosting;
using Squirix.Server.TestKit.Networking;
using Squirix.Testing.ClusterHosting.Cache.MultiNode.Failover;
using Squirix.Testing.ClusterHosting.Fixtures;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.ChaosTests.Cache.MultiNode.Failover;

/// <summary>Public-SDK workloads for the isolated Linux process cluster managed by tools/chaos/run.cs.</summary>
[Property("Suite", "ProcessChaos")]
public sealed class ProcessChaosTests
{
    /// <summary>A full owner disk refuses a write; confirmed values and subsequent writes survive node and cluster restarts.</summary>
    /// <param name="cancellationToken">Test cancellation token.</param>
    [Test]
    [Explicit]
    [Timeout(300_000)]
    public async Task DiskFullRecoversConfirmedWrites(CancellationToken cancellationToken)
    {
        var control = Required("SQUIRIX_CHAOS_CONTROL");
        var endpoints = Required("SQUIRIX_CHAOS_ENDPOINTS").Split(';');
        var ranges = await ReadRangesAsync(control, endpoints, cancellationToken);
        var keys = ProcessRegisterKeys.DiskKeys(in ranges[0]);
        var confirmed = new Dictionary<string, string>(StringComparer.Ordinal);
        for (var i = 0; i < 4; i++)
            confirmed.Add(keys[i], DiskPayload(i + 1));

        await using (var client = await ConnectAsync(endpoints, cancellationToken))
        {
            var cache = await client.GetCacheAsync<string>("disk-recovery", cancellationToken);
            foreach (var (key, value) in confirmed)
                await cache.SetAsync(key, value, cancellationToken: cancellationToken);
            await AssertConfirmedAsync(cache, confirmed, cancellationToken);
            await File.WriteAllTextAsync(Path.Join(control, "disk-ready"), "ready", cancellationToken);
            await Progress.WaitForFileAsync(Path.Join(control, "disk-full"), cancellationToken);

            var refusal = await RequireDiskRefusalAsync(cache, keys[4], cancellationToken);
            await File.WriteAllTextAsync(Path.Join(control, "write-refused"), refusal, cancellationToken);
        }

        await Progress.WaitForFileAsync(Path.Join(control, "owner-restarted"), cancellationToken);
        await Progress.WaitForRoutesAsync(endpoints, cancellationToken);
        await using (var client = await ConnectAsync(endpoints, cancellationToken))
        {
            var cache = await client.GetCacheAsync<string>("disk-recovery", cancellationToken);
            await AssertConfirmedAsync(cache, confirmed, cancellationToken);
            var value = DiskPayload(127);
            await cache.SetAsync(keys[5], value, cancellationToken: cancellationToken);
            confirmed.Add(keys[5], value);
            await AssertConfirmedAsync(cache, confirmed, cancellationToken);
        }

        await File.WriteAllTextAsync(Path.Join(control, "recovery-verified"), "verified", cancellationToken);
        await Progress.WaitForFileAsync(Path.Join(control, "cluster-restarted"), cancellationToken);
        await Progress.WaitForRoutesAsync(endpoints, cancellationToken);
        foreach (var endpoint in endpoints)
        {
            await using var client = await ConnectAsync([endpoint], cancellationToken);
            var cache = await client.GetCacheAsync<string>("disk-recovery", cancellationToken);
            await AssertConfirmedAsync(cache, confirmed, cancellationToken);
        }
    }

    /// <summary>Checks histories across every externally controlled fault and again after all nodes recover.</summary>
    /// <param name="cancellationToken">Test cancellation token.</param>
    [Test]
    [Explicit]
    [Timeout(900_000)]
    public async Task ProcessFaultsKeepRegistersLinearizable(CancellationToken cancellationToken)
    {
        var control = Required("SQUIRIX_CHAOS_CONTROL");
        var endpoints = Required("SQUIRIX_CHAOS_ENDPOINTS").Split(';');
        var steps = int.Parse(Required("SQUIRIX_CHAOS_STEPS"), CultureInfo.InvariantCulture);
        var probeStep = int.Parse(Required("SQUIRIX_CHAOS_PROBE_STEP"), CultureInfo.InvariantCulture);
        var ranges = await ReadRangesAsync(control, endpoints, cancellationToken);
        await using var writer = await ConnectAsync(endpoints, cancellationToken);
        await using var reader = await ConnectAsync(endpoints, cancellationToken);
        await using var contender = await ConnectAsync(endpoints, cancellationToken);
        var competingCache = await contender.GetCacheAsync<long>("process-chaos", cancellationToken);
        var writeCache = await writer.GetCacheAsync<long>("process-chaos", cancellationToken);
        var readCache = await reader.GetCacheAsync<long>("process-chaos", cancellationToken);
        string? partitionKey = null;
        var histories = new List<(RegisterHistory History, string[] Keys, string Path)>();
        for (var step = 0; step < steps; step++)
        {
            var prefix = Path.Join(control, step.ToString(CultureInfo.InvariantCulture));
            var keys = ProcessRegisterKeys.KeysForStep(ranges, step);
            var workload = RegisterWorkload.Capture(writeCache, readCache, keys, competingCache);
            var (isolated, recoveredAt) = await RunStepAsync(workload, (control, prefix, step == probeStep, ranges, steps), histories, writeCache, endpoints, cancellationToken);
            partitionKey = isolated ?? partitionKey;

            foreach (var key in keys)
                _ = await Assert.That(workload.History.HasAcknowledgedWriteSince(key, recoveredAt)).IsTrue().Because($"{prefix}: key {key} must accept a write after recovery");
            var (_, reads) = workload.History.StartedAfter(0);
            _ = await Assert.That(reads).IsGreaterThan(0);
            _ = await Assert.That(await workload.History.VerifyAsync(cancellationToken)).IsEmpty().Because(prefix);
        }

        await VerifyRestartAsync(control, endpoints, ranges, histories, partitionKey, cancellationToken);
    }

    /// <summary>Read the stopped voters mounted read-only during the all-down interval.</summary>
    /// <param name="cancellationToken">Test cancellation.</param>
    /// <exception cref="InvalidDataException">The number of stopped voters is unsupported.</exception>
    [Test]
    [Explicit]
    [Timeout(60_000)]
    public async Task ReadStoppedVoters(CancellationToken cancellationToken)
    {
        var count = int.Parse(Required("SQUIRIX_AUDIT_REPLICAS"), CultureInfo.InvariantCulture);
        if (count is not (3 or 5))
            throw new InvalidDataException("Expected three or five stopped volumes.");

        var volumes = new string[count];
        for (var i = 0; i < count; i++)
            volumes[i] = string.Create(CultureInfo.InvariantCulture, $"/voter{i}/cluster");

        var effects = RegisterEffectAudit.Read(volumes, "process-chaos", cancellationToken);
        _ = await Assert.That(effects.Count).IsGreaterThan(0);
        var file = Required("SQUIRIX_AUDIT_PHASE") switch
        {
            "checkpoint" => "register-checkpoint.json",
            "recovered" => "register-effects.json",
            _ => throw new InvalidDataException("Unknown register audit phase."),
        };
        var path = Path.Join(Required("SQUIRIX_CHAOS_CONTROL"), file);
        await File.WriteAllTextAsync(path, JsonSerializer.Serialize(effects, HistoryJsonContext.Default.Effects), cancellationToken);
    }

    /// <summary>Replays a saved artifact without starting any server.</summary>
    /// <param name="cancellationToken">Test cancellation token.</param>
    [Test]
    [Explicit]
    public async Task SavedHistoryHasLegalOrder(CancellationToken cancellationToken) =>
        _ = await Assert.That(await RegisterHistoryFile.CheckAsync(Required("SQUIRIX_CHAOS_HISTORY"), cancellationToken)).IsEmpty();

    private static async Task AssertConfirmedAsync(ICache<string> cache, Dictionary<string, string> confirmed, CancellationToken cancellationToken)
    {
        foreach (var (key, expected) in confirmed)
        {
            var actual = await cache.GetValueAsync(key, cancellationToken);
            _ = await Assert.That(actual.Found).IsTrue().Because($"confirmed key {key} must survive recovery");
            _ = await Assert.That(actual.Value).IsEqualTo(expected).Because($"confirmed value of {key} must survive recovery intact");
        }
    }

    private static ValueTask<ISquirixClient> ConnectAsync(string[] endpoints, CancellationToken cancellationToken) => SquirixClient.ConnectAsync(
        options =>
        {
            foreach (var endpoint in endpoints)
                options.Endpoints.Add(new Uri(endpoint));
            var token = Required("SQUIRIX_CHAOS_TOKEN");
            options.BearerTokenProvider = _ => ValueTask.FromResult(token);
        },
        cancellationToken);

    private static string DiskPayload(int seed)
    {
        var value = new byte[64 * 1024];
        for (var offset = 0; offset < value.Length; offset += SHA256.HashSizeInBytes)
            _ = SHA256.HashData(BitConverter.GetBytes(offset ^ seed), value.AsSpan(offset, SHA256.HashSizeInBytes));
        return Convert.ToBase64String(value);
    }

    private static string Missing(string name) => throw new InvalidOperationException($"{name} must be set by the process chaos runner.");

    private static List<RegisterEffectAudit.Effect> MissingEffects() => throw new InvalidDataException("Missing effects.");

    private static async Task<HistoryJsonContext.PartitionEvidence> ProbePartitionAsync(string prefix, string[] endpoints, string key, CancellationToken token)
    {
        var order = JsonSerializer.Deserialize(await File.ReadAllTextAsync(prefix + ".partition", token), HistoryJsonContext.Default.Int32Array);
        if (order == null || order.Length != endpoints.Length || new HashSet<int>(order).Count != order.Length)
            throw new InvalidDataException("Incomplete partition assignment.");

        // Use the same range as the target register, in a separate cache with no concurrent writers.
        const string cacheName = "partition-probe";
        var majority = order[^1];
        await using var voter = await ConnectAsync([endpoints[majority]], token);
        var cache = await voter.GetCacheAsync<long>(cacheName, token);
        var (read, _) = await FailoverSteps.RecoverAsync(cache, key, 1L, Stopwatch.GetTimestamp(), [], token);
        _ = await Assert.That((read.Found, read.Value)).IsEqualTo((true, 1L));

        var minority = order[..(order.Length / 2)];
        var probes = new Task<string[]>[minority.Length];
        for (var i = 0; i < minority.Length; i++)
            probes[i] = DynamicMinorityNativeProbe.VerifyIsolatedAsync(new Uri(endpoints[minority[i]]), Required("SQUIRIX_CHAOS_TOKEN"), cacheName, key, token);

        var refusals = await Task.WhenAll(probes);
        var retained = await cache.GetValueAsync(key, token);
        _ = await Assert.That((retained.Found, retained.Value)).IsEqualTo((true, 1L));
        return new HistoryJsonContext.PartitionEvidence(key, majority, minority, refusals, read.Value, retained.Value);
    }

    private static async Task ReadBackAsync(
        string control,
        string[] endpoints,
        List<(RegisterHistory History, string[] Keys, string Path)> histories,
        string? partitionKey,
        CancellationToken cancellationToken)
    {
        var readback = new long[endpoints.Length];
        for (var index = 0; index < endpoints.Length; index++)
        {
            await using var recovered = await ConnectAsync([endpoints[index]], cancellationToken);
            var cache = await recovered.GetCacheAsync<long>("process-chaos", cancellationToken);
            foreach (var history in histories)
                await VerifyHistoryAsync(cache, history, index == endpoints.Length - 1, cancellationToken);

            if (partitionKey != null)
            {
                var isolated = await recovered.GetCacheAsync<long>("partition-probe", cancellationToken);
                var result = await isolated.GetValueAsync(partitionKey, cancellationToken);
                _ = await Assert.That((result.Found, result.Value)).IsEqualTo((true, 1L));
                readback[index] = result.Value;
            }
        }

        if (partitionKey != null)
        {
            var report = JsonSerializer.Serialize(new HistoryJsonContext.Recovery(partitionKey, readback), HistoryJsonContext.Default.RecoveryInfo);
            await File.WriteAllTextAsync(Path.Join(control, "partition-recovery.json"), report, cancellationToken);
        }
    }

    private static async Task<List<RegisterEffectAudit.Effect>> ReadEffectsAsync(string control, string file, CancellationToken token)
    {
        var raw = await File.ReadAllBytesAsync(Path.Join(control, file), token);
        return JsonSerializer.Deserialize(raw, HistoryJsonContext.Default.Effects) ?? MissingEffects();
    }

    private static async Task<DynamicTopologyProbe.Interval[]> ReadRangesAsync(string control, string[] endpoints, CancellationToken cancellationToken)
    {
        var map = await DynamicTopologyProbe.ReadInitialMapAsync(new Uri(endpoints[0]), endpoints.Length, cancellationToken, Required("SQUIRIX_CHAOS_TOKEN"));
        var path = Path.Join(control, "target-group");
        await File.WriteAllTextAsync(path + ".tmp", map.Ownership[0].Group, cancellationToken);
        File.Move(path + ".tmp", path);
        return map.Ownership;
    }

    private static async Task ReadRecoveredAsync(ICache<long> cache, string key, RegisterHistory history, CancellationToken cancellationToken)
    {
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeout.CancelAfter(TimeSpan.FromMinutes(1));
        while (true)
        {
            try
            {
                _ = await history.ReadRegisterAsync(cache, key, timeout.Token);
                return;
            }
            catch (SquirixTransportException exception) when (exception.StatusCode is CacheTransportStatusCode.Unavailable or CacheTransportStatusCode.DeadlineExceeded)
            {
                // Every failed call has already been captured.
            }

            await Task.Delay(TimeSpan.FromMilliseconds(100), TimeProvider.System, timeout.Token);
        }
    }

    private static async Task<string> RequireDiskRefusalAsync(ICache<string> cache, string key, CancellationToken cancellationToken)
    {
        var pending = DiskPayload(0);
        CommitOutcomeUnknownException? refusal = null;
        try
        {
            await cache.SetAsync(key, pending, cancellationToken: cancellationToken);
        }
        catch (CommitOutcomeUnknownException exception)
        {
            refusal = exception;
        }

        _ = await Assert.That(refusal).IsNotNull().Because("the full owner must return the unknown-commit contract for its failed local append");
        return refusal!.ToString();
    }

    private static string Required(string name) => Environment.GetEnvironmentVariable(name) ?? Missing(name);

    private static async Task<(string? Isolated, long RecoveredAt)> RunStepAsync(
        RegisterWorkload workload,
        (string Control, string Prefix, bool Probe, DynamicTopologyProbe.Interval[] Ranges, int Steps) paths,
        List<(RegisterHistory History, string[] Keys, string Path)> histories,
        ICache<long> writeCache,
        string[] endpoints,
        CancellationToken cancellationToken)
    {
        var (control, prefix, probe, ranges, steps) = paths;
        var keys = workload.History.Keys;
        var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var running = workload.RunUntilAsync(done.Task, 10, stop.Token);
        histories.Add((workload.History, keys, prefix + ".history.json"));
        Exception? failure = null;
        try
        {
            await Progress.WaitForProgressAsync(workload.History, running, control, cancellationToken);
            await File.WriteAllTextAsync(prefix + ".ready", "ready", cancellationToken);
            var probeKey = probe ? ProcessRegisterKeys.KeysForStep(ranges, steps + 1)[0] : null;
            var isolated = await WaitForFaultRecoveryAsync(prefix, workload.History, writeCache, probeKey, endpoints, cancellationToken);
            var recoveredAt = Stopwatch.GetTimestamp();
            await Progress.WaitForRecoveredWritesAsync(workload.History, keys, recoveredAt, running, control, cancellationToken);
            return (isolated?.Key, recoveredAt);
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
            await RegisterHistoryFile.SaveAfterAsync(running, failure, (prefix + ".history.json", workload.History), false);
        }
    }

    private static async Task VerifyHistoryAsync(ICache<long> cache, (RegisterHistory History, string[] Keys, string Path) entry, bool last, CancellationToken cancellationToken)
    {
        var (history, keys, path) = entry;
        var complete = false;
        try
        {
            foreach (var key in keys)
                await ReadRecoveredAsync(cache, key, history, cancellationToken);
            complete = last;
        }
        finally
        {
            await RegisterHistoryFile.SaveAsync(path, history, CancellationToken.None, complete);
        }

        _ = await Assert.That(await history.VerifyAsync(cancellationToken)).IsEmpty().Because(path);
    }

    private static async Task VerifyRestartAsync(
        string control,
        string[] endpoints,
        DynamicTopologyProbe.Interval[] ranges,
        List<(RegisterHistory History, string[] Keys, string Path)> histories,
        string? partitionKey,
        CancellationToken cancellationToken)
    {
        var groups = new Dictionary<string, string>(StringComparer.Ordinal);
        var writes = new List<RegisterWrite>(histories.Count);
        foreach (var entry in CollectionsMarshal.AsSpan(histories))
        {
            for (var i = 0; i < entry.Keys.Length; i++)
                groups.Add(entry.Keys[i], ranges[i].Group);

            writes.AddRange(entry.History.Snapshot().Writes);
        }

        var probe = ProcessRegisterKeys.KeysForStep(ranges, histories.Count + 1)[0];
        var manifest = new HistoryJsonContext.Manifest(groups, probe);
        await File.WriteAllTextAsync(Path.Join(control, "register-groups.json"), JsonSerializer.Serialize(manifest, HistoryJsonContext.Default.ManifestInfo), cancellationToken);
        await File.WriteAllTextAsync(Path.Join(control, "register-writers-stopped"), "stopped", cancellationToken);
        await Progress.WaitForFileAsync(Path.Join(control, "cluster-restarted"), cancellationToken);

        // A durable majority can acknowledge the final frame before any voter checkpoints CommitIndex.
        // Read through the new leaders before taking the second offline cut. No probe writes may intervene.
        await Progress.WaitForRoutesAsync(endpoints, cancellationToken);
        await ReadBackAsync(control, endpoints, histories, partitionKey, cancellationToken);
        await File.WriteAllTextAsync(Path.Join(control, "register-readback-complete"), "verified", cancellationToken);
        await Progress.WaitForFileAsync(Path.Join(control, "register-audit-ready"), cancellationToken);
        await Progress.WaitForRoutesAsync(endpoints, cancellationToken);
        var checkpoint = await ReadEffectsAsync(control, "register-checkpoint.json", cancellationToken);
        var effects = await ReadEffectsAsync(control, "register-effects.json", cancellationToken);
        RegisterEffects.VerifyCheckpoint(checkpoint, effects);

        // The DNS progress probe uses its own key outside every recorded register.
        if (!string.Equals(Required("SQUIRIX_CHAOS_PROBE_STEP"), "-1", StringComparison.Ordinal))
            _ = effects.RemoveAll(item => string.Equals(item.Key, probe, StringComparison.Ordinal));

        foreach (var effect in effects)
            _ = await Assert.That(effect.Group).IsEqualTo(groups[effect.Key]);

        RegisterEffects.Verify([.. writes], effects);
        await using var restarted = await ConnectAsync(endpoints, cancellationToken);
        var restartedCache = await restarted.GetCacheAsync<long>("process-chaos", cancellationToken);
        foreach (var key in ProcessRegisterKeys.KeysForStep(ranges, histories.Count))
            await restartedCache.SetAsync(key, 1L, cancellationToken: cancellationToken);
    }

    private static async Task<HistoryJsonContext.PartitionEvidence?> WaitForFaultRecoveryAsync(
        string prefix,
        RegisterHistory history,
        ICache<long> cache,
        string? probeKey,
        string[] endpoints,
        CancellationToken cancellationToken)
    {
        await Progress.WaitForFileAsync(prefix + ".active", cancellationToken);
        var active = history.EventCount;
        if (probeKey != null)
        {
            await Progress.WaitForFileAsync(prefix + ".probe-start", cancellationToken);
            const long expected = 1L;
            var (read, _) = await FailoverSteps.RecoverAsync(cache, probeKey, expected, Stopwatch.GetTimestamp(), [], cancellationToken);
            _ = await Assert.That(read.Found).IsTrue().Because("the client must read its write while the killed leader is still down");
            _ = await Assert.That(read.Value).IsEqualTo(expected);
            await File.WriteAllTextAsync(prefix + ".probe-done", "done", cancellationToken);
        }

        var partition = File.Exists(prefix + ".partition") ? await ProbePartitionAsync(prefix, endpoints, history.Keys[0], cancellationToken) : null;

        // The controller keeps the fault active until it sees the complete observation.
        await Progress.WaitForFileAsync(prefix + ".closing", cancellationToken);
        var closing = history.EventCount;
        await File.WriteAllTextAsync(
            prefix + ".pending",
            JsonSerializer.Serialize(new HistoryJsonContext.Overlap(active, closing, partition), HistoryJsonContext.Default.OverlapInfo),
            cancellationToken);
        File.Move(prefix + ".pending", prefix + ".overlap");
        await Progress.WaitForFileAsync(prefix + ".done", cancellationToken);
        await File.WriteAllTextAsync(prefix + ".recovered", history.EventCount.ToString(CultureInfo.InvariantCulture), cancellationToken);
        return partition;
    }

    private static class Progress
    {
        internal static Task WaitForRoutesAsync(string[] endpoints, CancellationToken token)
        {
            // HTTP readiness can precede discovery of data leaders on individual bootstrap nodes.
            var credential = Required("SQUIRIX_CHAOS_TOKEN");
            var probes = new Task[endpoints.Length];
            for (var index = 0; index < endpoints.Length; index++)
                probes[index] = DynamicTopologyProbe.WaitForServingGroupsAsync(new Uri(endpoints[index]), endpoints.Length, token, credential);

            return Task.WhenAll(probes);
        }

        internal static async Task WaitForFileAsync(string path, CancellationToken cancellationToken)
        {
            using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            timeout.CancelAfter(TimeSpan.FromMinutes(3));
            while (!File.Exists(path))
            {
                CheckAbort(Path.GetDirectoryName(path)!);
                await Task.Delay(TimeSpan.FromMilliseconds(100), TimeProvider.System, timeout.Token);
            }
        }

        internal static async Task WaitForProgressAsync(RegisterHistory history, Task running, string control, CancellationToken cancellationToken)
        {
            using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            timeout.CancelAfter(TimeSpan.FromMinutes(1));
            while (history.StartedAfter(0) is var progress && (progress.AckedWrites < 3 || progress.Reads < 3))
            {
                CheckAbort(control);
                if (running.IsCompleted)
                    await running;
                await Task.Delay(TimeSpan.FromMilliseconds(100), TimeProvider.System, timeout.Token);
            }
        }

        internal static async Task WaitForRecoveredWritesAsync(
            RegisterHistory history,
            string[] keys,
            long recoveredAt,
            Task running,
            string control,
            CancellationToken cancellationToken)
        {
            using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            timeout.CancelAfter(TimeSpan.FromMinutes(1));
            foreach (var key in keys)
                while (!history.HasAcknowledgedWriteSince(key, recoveredAt))
                {
                    CheckAbort(control);
                    if (running.IsCompleted)
                        await running;
                    await Task.Delay(TimeSpan.FromMilliseconds(100), TimeProvider.System, timeout.Token);
                }
        }

        private static void CheckAbort(string control)
        {
            if (File.Exists(Path.Join(control, "abort")))
                throw new InvalidOperationException("The process fault controller aborted the run.");
        }
    }
}
