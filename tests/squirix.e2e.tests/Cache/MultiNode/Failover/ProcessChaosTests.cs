using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Security.Cryptography;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Client;
using Squirix.E2ETests.Fixtures;
using Squirix.Server.TestKit.Networking;
using Squirix.Transport;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.E2ETests.Cache.MultiNode.Failover;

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
        var tags = await ReadGroupTagsAsync(control, endpoints, cancellationToken);
        var keys = DiskKeys(tags[0]);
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
            await WaitForFileAsync(Path.Join(control, "disk-full"), cancellationToken);

            var refusal = await RequireDiskRefusalAsync(cache, keys[4], cancellationToken);
            await File.WriteAllTextAsync(Path.Join(control, "write-refused"), refusal, cancellationToken);
        }

        await WaitForFileAsync(Path.Join(control, "owner-restarted"), cancellationToken);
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
        await WaitForFileAsync(Path.Join(control, "cluster-restarted"), cancellationToken);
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
        var tags = await ReadGroupTagsAsync(control, endpoints, cancellationToken);
        await using var writer = await ConnectAsync(endpoints, cancellationToken);
        await using var reader = await ConnectAsync(endpoints, cancellationToken);
        var writeCache = await writer.GetCacheAsync<long>("process-chaos", cancellationToken);
        var readCache = await reader.GetCacheAsync<long>("process-chaos", cancellationToken);
        var histories = new List<(RegisterHistory History, string[] Keys, string Path)>();
        for (var step = 0; step < steps; step++)
        {
            var prefix = Path.Join(control, step.ToString(CultureInfo.InvariantCulture));
            var keys = KeysForStep(tags, step);
            var workload = new RegisterWorkload(writeCache, readCache, keys) { Pace = TimeSpan.FromMilliseconds(100) };
            var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            long recoveredAt;
            var stop = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            try
            {
                var running = workload.RunUntilAsync(done.Task, 10, stop.Token);
                histories.Add((workload.History, keys, prefix + ".history.json"));
                var failed = false;
                try
                {
                    await WaitForProgressAsync(workload.History, running, control, cancellationToken);
                    await File.WriteAllTextAsync(prefix + ".ready", "ready", cancellationToken);
                    var probeKey = step == probeStep ? KeysForStep(tags, steps + 1)[0] : null;
                    await WaitForFaultRecoveryAsync(prefix, writeCache, probeKey, cancellationToken);
                    recoveredAt = Stopwatch.GetTimestamp();
                    await WaitForRecoveredWritesAsync(workload.History, keys, recoveredAt, running, control, cancellationToken);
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
                    await RegisterHistoryFile.SaveAfterAsync(running, failed && stop.IsCancellationRequested, (prefix + ".history.json", workload.History));
                }
            }
            finally
            {
                stop.Dispose();
            }

            foreach (var key in keys)
                _ = await Assert.That(workload.History.HasAcknowledgedWriteSince(key, recoveredAt)).IsTrue().Because($"{prefix}: key {key} must accept a write after recovery");
            var (_, reads) = workload.History.StartedAfter(0);
            _ = await Assert.That(reads).IsGreaterThan(0);
            _ = await Assert.That(workload.History.Check(cancellationToken)).IsEmpty().Because(prefix);
        }

        await VerifyRestartAsync(control, endpoints, tags, histories, cancellationToken);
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

    private static void CheckAbort(string control)
    {
        if (File.Exists(Path.Join(control, "abort")))
            throw new InvalidOperationException("The process fault controller aborted the run.");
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

    private static string[] DiskKeys(string tag)
    {
        var keys = new string[6];
        for (var i = 0; i < keys.Length; i++)
            keys[i] = string.Create(CultureInfo.InvariantCulture, $"confirmed-{i}:{{{tag}}}");
        return keys;
    }

    private static string DiskPayload(int seed)
    {
        var value = new byte[64 * 1024];
        for (var offset = 0; offset < value.Length; offset += SHA256.HashSizeInBytes)
            _ = SHA256.HashData(BitConverter.GetBytes(offset ^ seed), value.AsSpan(offset, SHA256.HashSizeInBytes));
        return Convert.ToBase64String(value);
    }

    private static string[] KeysForStep(string[] tags, int step)
    {
        var keys = new string[tags.Length];
        for (var i = 0; i < keys.Length; i++)
            keys[i] = string.Create(CultureInfo.InvariantCulture, $"step-{step}-{i}:{{{tags[i]}}}");
        return keys;
    }

    private static async Task<string[]> ReadGroupTagsAsync(string control, string[] endpoints, CancellationToken cancellationToken)
    {
        var groups = await DynamicTopologyProbe.ReadGroupKeysAsync(
            new Uri(endpoints[0]), endpoints.Length, cancellationToken, Required("SQUIRIX_CHAOS_TOKEN"));
        var ordered = new List<KeyValuePair<string, string>>(groups);
        ordered.Sort(static (left, right) => StringComparer.Ordinal.Compare(left.Value, right.Value));

        var path = Path.Join(control, "target-group");
        await File.WriteAllTextAsync(path + ".tmp", ordered[0].Key, cancellationToken);
        File.Move(path + ".tmp", path);
        var tags = new string[ordered.Count];
        for (var index = 0; index < tags.Length; index++)
            tags[index] = ordered[index].Value;

        return tags;
    }

    private static string Missing(string name) => throw new InvalidOperationException($"{name} must be set by the process chaos runner.");

    private static async Task ReadRecoveredAsync(ICache<long> cache, string key, RegisterHistory history, CancellationToken cancellationToken)
    {
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeout.CancelAfter(TimeSpan.FromMinutes(1));
        while (true)
        {
            var start = Stopwatch.GetTimestamp();
            try
            {
                var value = await cache.GetValueAsync(key, timeout.Token);
                history.RecordRead(new RegisterRead(key, start, Stopwatch.GetTimestamp(), value.Found ? value.Value : 0));
                return;
            }
            catch (SquirixTransportException exception) when (exception.StatusCode is CacheTransportStatusCode.Unavailable or CacheTransportStatusCode.DeadlineExceeded)
            {
                history.RecordReadFailure(key, start, Stopwatch.GetTimestamp());
            }

            await Task.Delay(TimeSpan.FromMilliseconds(100), TimeProvider.System, timeout.Token);
        }
    }

    private static string Required(string name) => Environment.GetEnvironmentVariable(name) ?? Missing(name);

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

    private static async Task VerifyHistoryAsync(ICache<long> cache, (RegisterHistory History, string[] Keys, string Path) entry, CancellationToken cancellationToken)
    {
        var (history, keys, path) = entry;
        try
        {
            foreach (var key in keys)
                await ReadRecoveredAsync(cache, key, history, cancellationToken);
        }
        finally
        {
            await RegisterHistoryFile.SaveAsync(path, history, CancellationToken.None);
        }

        _ = await Assert.That(history.Check(cancellationToken)).IsEmpty().Because(path);
    }

    private static async Task VerifyRestartAsync(
        string control,
        string[] endpoints,
        string[] tags,
        List<(RegisterHistory History, string[] Keys, string Path)> histories,
        CancellationToken cancellationToken)
    {
        await File.WriteAllTextAsync(Path.Join(control, "register-writers-stopped"), "stopped", cancellationToken);
        await WaitForFileAsync(Path.Join(control, "cluster-restarted"), cancellationToken);
        foreach (var endpoint in endpoints)
        {
            await using var recovered = await ConnectAsync([endpoint], cancellationToken);
            var cache = await recovered.GetCacheAsync<long>("process-chaos", cancellationToken);
            foreach (var history in histories)
                await VerifyHistoryAsync(cache, history, cancellationToken);
        }

        await using var restarted = await ConnectAsync(endpoints, cancellationToken);
        var restartedCache = await restarted.GetCacheAsync<long>("process-chaos", cancellationToken);
        foreach (var key in KeysForStep(tags, histories.Count))
            await restartedCache.SetAsync(key, 1L, cancellationToken: cancellationToken);
    }

    private static async Task WaitForFaultRecoveryAsync(string prefix, ICache<long> cache, string? probeKey, CancellationToken cancellationToken)
    {
        if (probeKey != null)
        {
            await WaitForFileAsync(prefix + ".probe-start", cancellationToken);
            const long expected = 1L;
            var (read, _) = await FailoverSteps.RecoverAsync(cache, probeKey, expected, Stopwatch.GetTimestamp(), [], cancellationToken);
            _ = await Assert.That(read.Found).IsTrue().Because("the client must read its write while the killed leader is still down");
            _ = await Assert.That(read.Value).IsEqualTo(expected);
            await File.WriteAllTextAsync(prefix + ".probe-done", "done", cancellationToken);
        }

        await WaitForFileAsync(prefix + ".done", cancellationToken);
    }

    private static async Task WaitForFileAsync(string path, CancellationToken cancellationToken)
    {
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeout.CancelAfter(TimeSpan.FromMinutes(3));
        while (!File.Exists(path))
        {
            CheckAbort(Path.GetDirectoryName(path)!);
            await Task.Delay(TimeSpan.FromMilliseconds(100), TimeProvider.System, timeout.Token);
        }
    }

    private static async Task WaitForProgressAsync(RegisterHistory history, Task running, string control, CancellationToken cancellationToken)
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

    private static async Task WaitForRecoveredWritesAsync(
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
}
