extern alias Sdk;

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Runtime.InteropServices;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Client;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Mtls;
using Squirix.Server.TestKit.Networking;
using Squirix.Testing.ClusterHosting.Cluster;
using Squirix.Testing.ClusterHosting.Fixtures.ProcessHosting;
using Squirix.Transport;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using ClusterNativeRedirect = Sdk::Squirix.Networking.Scurry.ClusterNativeRedirect;

namespace Squirix.PerformanceTests.Cluster;

/// <summary>Measures client and handoff costs for a populated range across the phases of a single server revision.</summary>
[NotInParallel]
[Category("Rebalance")]
public sealed class DynamicRebalancePerformanceTests
{
    private const int ProbeKeys = 48;
    private const int Replicas = 3;
    private const int Workers = 4;
    private static readonly TimeSpan SteadyWindow = TimeSpan.FromSeconds(3);

    private enum Outcome : byte
    {
        Success = 0,
        TransportFailure = 1,
        UnknownCommit = 2,
    }

    /// <summary>Records foreground requests and handoff phases for a selected workload.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Timeout(240_000)]
    public async Task MeasuresRebalanceWorkload(CancellationToken token)
    {
        var run = RunSettings.Read();
        using var root = new TempDirectory("dynamic-rebalance-performance");
        var cluster = new Guid(621, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
        var genesis = Path.Join(root, "genesis.json");
        using var first = Node("n1");
        using var second = Node("n2");
        using var third = Node("n3");
        using var candidate = Node("rebalance-candidate");
        DynamicProcessNode[] nodes = [first, second, third];
        await DynamicDeployment.WriteGenesisAsync((root, genesis, cluster), nodes, token);
        await File.WriteAllBytesAsync(Path.Join(root, candidate.NodeId + ".pfx"), SharedClusterCertificates.GetNodePfx(candidate.NodeId), token);
        await using var initial = await first.StartBeforeReadyAsync(root, cluster, genesis, Replicas, token);
        await using var next = await second.StartBeforeReadyAsync(root, cluster, genesis, Replicas, token);
        await using var last = await third.StartBeforeReadyAsync(root, cluster, genesis, Replicas, token);
        await MeasureAsync(run, (root, cluster), (nodes, candidate), [initial, next, last], token);
    }

    private static string[][] CreateLoadKeys(string workload)
    {
        // Keep the hash search out of timed phases. Braces are literal bytes, not a routing instruction.
        var keys = new string[Workers][];
        for (var worker = 0; worker < Workers; worker++)
        {
            keys[worker] = new string[16];
            for (var i = 0; i < 16; i++)
            {
                var index = string.Equals(workload, "hot", StringComparison.Ordinal) ? 0 : i;
                var key = string.Create(CultureInfo.InvariantCulture, $"load-{worker}-{index}");
                keys[worker][i] = workload switch
                {
                    "tagged" => RangeProcessKeys.Moving("{process4193}" + key),
                    "hot" or "large" => RangeProcessKeys.Moving(key),
                    "skewed" => i < 14 ? RangeProcessKeys.Moving(key) : RangeProcessKeys.Retained(key),
                    _ => key,
                };
            }
        }

        return keys;
    }

    private static JsonObject Distribution(List<double> values)
    {
        values.Sort();
        return new JsonObject
        {
            ["count"] = values.Count,
            ["p50Ms"] = values.Count == 0 ? null : values[(values.Count - 1) / 2],
            ["p95Ms"] = values.Count < 20 ? null : values[(((values.Count * 95) + 99) / 100) - 1],
            ["p99Ms"] = values.Count < 100 ? null : values[(((values.Count * 99) + 99) / 100) - 1],
        };
    }

    private static string FailureReason(SquirixTransportException error, bool write)
    {
        // Keep stable protocol details only. Transport messages can contain endpoint or key data.
        var detail = error.Message switch
        {
            ClusterNativeRedirect.Retry or ClusterNativeRedirect.RouteUnavailable or ClusterNativeRedirect.Detail or ClusterNativeRedirect.ExpiryNotStarted
                or "read_quorum_unconfirmed" or "read_index_unapplied" or "replica_leader_changed" or "replica_expiration_pending" => error.Message,
            _ => "other",
        };
        return $"{(write ? "write" : "read")} {error.StatusCode} {detail}";
    }

    private static JsonArray FailureSamples(List<Sample>[] observations)
    {
        var failures = new JsonArray();
        for (var worker = 0; worker < observations.Length; worker++)
        {
            var retained = 0;
            foreach (ref readonly var sample in CollectionsMarshal.AsSpan(observations[worker]))
            {
                if (sample.Result == Outcome.Success)
                    continue;

                JsonNode failure = new JsonObject
                {
                    ["worker"] = worker,
                    ["start"] = sample.Start,
                    ["stop"] = sample.Stop,
                    ["reason"] = sample.Failure ?? "write COMMIT_OUTCOME_UNKNOWN",
                };
                failures.Add(failure);
                if (++retained == 16)
                    break;
            }
        }

        return failures;
    }

    private static bool Includes(ReadOnlySpan<(long From, long To)> windows, in Sample sample)
    {
        foreach (var (from, to) in windows)
        {
            // Retain slow calls crossing a phase boundary and count each call once by its start time.
            if (sample.Start >= from && sample.Start < to)
                return true;
        }

        return false;
    }

    private static async Task MeasureAsync(
        RunSettings run,
        (string Directory, Guid Cluster) deployment,
        (DynamicProcessNode[] Founders, DynamicProcessNode Candidate) nodes,
        ServerProcess[] originals,
        CancellationToken token)
    {
        var seed = nodes.Founders[0];
        var (source, epoch, _) = await DynamicTopologyProbe.ReadOwnershipAsync(seed.Uri, ProbeKey(0), 1, token);
        var options = new SquirixClientOptions();
        options.Endpoints.Add(seed.Uri);
        await using var client = await SquirixClient.ConnectAsync(options, DynamicProcessTls.CreateClientOptions(), token);
        var cache = await client.GetCacheAsync<string>("rebalance-performance", token);
        var payload = new string('v', run.PayloadBytes);
        var keys = CreateLoadKeys(run.Workload);
        await SeedAsync(cache, keys, payload, token);

        var prefix = Path.Join(run.Results, "rebalance");
        var memory = new JsonObject { ["beforeJoin"] = ReadMemory(originals) };
        await SaveMetricsAsync(prefix + ".before", originals, token);
        var complete = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var load = new Task<List<Sample>>[Workers];
        var started = Stopwatch.GetTimestamp();
        for (var worker = 0; worker < Workers; worker++)
            load[worker] = RunLoadAsync(cache, (keys[worker], payload), complete.Task, token);

        try
        {
            await Task.Delay(SteadyWindow, TimeProvider.System, token);
            var joinAt = Stopwatch.GetTimestamp();
            await using var joined = await nodes.Candidate.JoinAsync(deployment.Directory, deployment.Cluster, seed, Replicas, token);
            ServerProcess[] members = [.. originals, joined];
            memory["joined"] = ReadMemory(members);
            await DynamicDeployment.RequestExpansionAsync(deployment.Directory, deployment.Cluster, nodes.Founders, nodes.Candidate, token);
            var (_, (target, finalEpoch, voters)) = await ObserveAsync(members, joined.Uri, seed.Uri, epoch + 2, token);
            var cutoverAt = Stopwatch.GetTimestamp();
            await Task.Delay(SteadyWindow, TimeProvider.System, token);
            var finished = Stopwatch.GetTimestamp();
            _ = complete.TrySetResult();
            var observations = await Task.WhenAll(load);

            await VerifyCutoverAsync(cache, (source, epoch), (target, finalEpoch, voters), nodes.Candidate, payload, token);

            memory["afterCutover"] = ReadMemory(members);
            await SaveMetricsAsync(prefix + ".after", members, token);
            foreach (var process in members)
                await process.StopAsync(token);

            await DynamicHandoffProgress.SaveAsync(prefix, members, source, target, token);
            await SaveReportAsync(run, prefix, observations, memory, (source, target), (started, joinAt, cutoverAt, finished), token);
        }
        finally
        {
            _ = complete.TrySetResult();
            _ = await Task.WhenAll(load);
        }
    }

    private static DynamicProcessNode Node(string name) => new(name, observeHandoff: true) { AcceptExpansion = true };

    private static async Task<(Uri Observer, (string GroupId, ulong Epoch, string[] Voters) Placement)> ObserveAsync(
        ServerProcess[] members,
        Uri joined,
        Uri seed,
        ulong epoch,
        CancellationToken token)
    {
        try
        {
            return await DynamicTopologyProbe.ObserveCutoverAsync(joined, seed, ProbeKey(0), epoch, token);
        }
        catch (Exception error) when (error is TimeoutException or OperationCanceledException)
        {
            Array.ForEach(members, static member => _ = member.CaptureFailure());
            throw;
        }
    }

    private static string ProbeKey(int index) => RangeProcessKeys.Moving(string.Create(CultureInfo.InvariantCulture, $"sample-{index}"));

    private static JsonArray ReadMemory(ServerProcess[] nodes)
    {
        var readings = new JsonArray();
        foreach (var node in nodes)
        {
            using var process = Process.GetProcessById(node.Id);
            JsonNode reading = new JsonObject
            {
                ["pid"] = node.Id,
                ["workingSetBytes"] = process.WorkingSet64,
                ["peakWorkingSetBytes"] = process.PeakWorkingSet64,
            };
            readings.Add(reading);
        }

        return readings;
    }

    private static async Task<List<Sample>> RunLoadAsync(ICache<string> cache, (string[] Keys, string Payload) workload, Task complete, CancellationToken token)
    {
        var samples = new List<Sample>();
        var sequence = 0;
        while (!complete.IsCompleted)
        {
            var key = workload.Keys[sequence & 15];
            var start = Stopwatch.GetTimestamp();
            var write = (sequence & 16) != 0;
            var outcome = Outcome.Success;
            string? failure = null;
            try
            {
                if (write)
                {
                    await cache.SetAsync(key, workload.Payload, cancellationToken: token);
                }
                else
                {
                    var response = await cache.GetValueAsync(key, token);
                    if (!response.Found || !string.Equals(response.Value, workload.Payload, StringComparison.Ordinal))
                        throw new InvalidDataException("A foreground read lost or changed an acknowledged value.");
                }
            }
            catch (SquirixTransportException error)
            {
                token.ThrowIfCancellationRequested();
                outcome = Outcome.TransportFailure;
                failure = FailureReason(error, write);
            }
            catch (CommitOutcomeUnknownException) when (write)
            {
                token.ThrowIfCancellationRequested();
                outcome = Outcome.UnknownCommit;
            }

            samples.Add(new Sample(start, Stopwatch.GetTimestamp(), write, outcome, failure));
            sequence++;
            await Task.Delay(TimeSpan.FromMilliseconds(1), TimeProvider.System, token);
        }

        return samples;
    }

    private static async Task SaveMetricsAsync(string prefix, ServerProcess[] nodes, CancellationToken token)
    {
        for (var i = 0; i < nodes.Length; i++)
        {
            var node = nodes[i];
            var metrics = await node.HttpClient.GetStringAsync(new Uri(node.ManagementUri, "/metrics"), token);
            await File.WriteAllTextAsync(string.Create(CultureInfo.InvariantCulture, $"{prefix}.node-{i}.prom"), metrics, token);
        }
    }

    private static async Task SaveReportAsync(
        RunSettings run,
        string prefix,
        List<Sample>[] observations,
        JsonObject memory,
        (string Source, string Target) groups,
        (long Started, long Join, long Cutover, long Finished) time,
        CancellationToken token)
    {
        var batches = JsonNode.Parse(await File.ReadAllTextAsync(prefix + ".batches.json", token))!.AsObject();
        var fence = new List<(long From, long To)>();
        foreach (var attempt in batches["attempts"]!.AsArray())
        {
            if (string.Equals((string?)attempt!["sourceGroup"], groups.Source, StringComparison.Ordinal) &&
                string.Equals((string?)attempt["targetGroup"], groups.Target, StringComparison.Ordinal) && (double?)attempt["stallMs"] > 0 &&
                (long?)attempt["frozenAt"] is { } start && (long?)attempt["activatedAt"] is { } end && end > start)
                fence.Add((start, end));
        }

        _ = await Assert.That(fence.Count).IsGreaterThan(0);
        var report = new JsonObject
        {
            ["revision"] = run.Revision,
            ["workload"] = run.Workload,
            ["runtime"] = Environment.Version.ToString(),
            ["replicas"] = Replicas,
            ["workers"] = Workers,
            ["sourceGroup"] = groups.Source,
            ["targetGroup"] = groups.Target,
            ["probeKeys"] = ProbeKeys,
            ["payloadBytes"] = run.PayloadBytes,
            ["serverMemory"] = memory,
            ["ticksPerSecond"] = Stopwatch.Frequency,
            ["joinAt"] = time.Join,
            ["cutoverAt"] = time.Cutover,
            ["failureSamples"] = FailureSamples(observations),
            ["joinToCutoverMs"] = Stopwatch.GetElapsedTime(time.Join, time.Cutover).TotalMilliseconds,
            ["beforeJoin"] = Summarize(observations, [(time.Started, time.Join)]),
            ["duringJoin"] = Summarize(observations, [(time.Join, time.Cutover)]),
            ["duringFence"] = Summarize(observations, fence),
            ["afterCutover"] = Summarize(observations, [(time.Cutover, time.Finished)]),
        };
        await File.WriteAllTextAsync(prefix + ".json", report.ToJsonString(), token);
    }

    private static async Task SeedAsync(ICache<string> cache, string[][] keys, string payload, CancellationToken token)
    {
        for (var i = 0; i < ProbeKeys; i++)
            await cache.SetAsync(ProbeKey(i), payload, cancellationToken: token);

        for (var i = 0; i < Workers; i++)
            for (var sequence = 0; sequence < 16; sequence++)
                await cache.SetAsync(keys[i][sequence], payload, cancellationToken: token);
    }

    private static JsonObject Summarize(List<Sample>[] observations, List<(long From, long To)> windows)
    {
        var read = new List<double>();
        var write = new List<double>();
        var failures = new JsonObject();
        var transportFailures = 0;
        var unknownCommits = 0;
        foreach (var samples in observations)
            foreach (ref readonly var sample in CollectionsMarshal.AsSpan(samples))
            {
                if (!Includes(CollectionsMarshal.AsSpan(windows), in sample))
                    continue;

                if (sample.Result == Outcome.Success)
                {
                    (sample.Write ? write : read).Add(Stopwatch.GetElapsedTime(sample.Start, sample.Stop).TotalMilliseconds);
                }
                else if (sample.Result == Outcome.UnknownCommit)
                {
                    unknownCommits++;
                }
                else
                {
                    transportFailures++;
                    var reason = sample.Failure!;
                    failures[reason] = ((int?)failures[reason] ?? 0) + 1;
                }
            }

        var duration = 0.0;
        foreach (var (from, to) in CollectionsMarshal.AsSpan(windows))
            duration += Stopwatch.GetElapsedTime(from, to).TotalSeconds;

        return new JsonObject
        {
            ["seconds"] = duration,
            ["successfulPerSecond"] = (read.Count + write.Count) / duration,
            ["reads"] = Distribution(read),
            ["writes"] = Distribution(write),
            ["transportFailures"] = transportFailures,
            ["failureReasons"] = failures,
            ["unknownCommits"] = unknownCommits,
        };
    }

    private static async Task VerifyCutoverAsync(
        ICache<string> cache,
        (string Source, ulong Epoch) initial,
        (string Target, ulong FinalEpoch, string[] Voters) placement,
        DynamicProcessNode candidate,
        string payload,
        CancellationToken token)
    {
        var (source, epoch) = initial;
        var (target, finalEpoch, voters) = placement;
        _ = await Assert.That(target).IsNotEqualTo(source);
        _ = await Assert.That(finalEpoch).IsEqualTo(epoch + 2);
        _ = await Assert.That(voters.Length).IsEqualTo(Replicas);
        _ = await Assert.That(Array.IndexOf(voters, candidate.NodeId)).IsGreaterThanOrEqualTo(0);
        for (var i = 0; i < ProbeKeys; i++)
            _ = await Assert.That((await cache.GetValueAsync(ProbeKey(i), token)).Value).IsEqualTo(payload);
    }

    private readonly record struct Sample(long Start, long Stop, bool Write, Outcome Result, string? Failure);

    private sealed record RunSettings(string Workload, string Revision, string Results, int PayloadBytes)
    {
        internal static RunSettings Read()
        {
            var workload = Environment.GetEnvironmentVariable("SQUIRIX_REBALANCE_WORKLOAD");
            if (workload is not ("uniform" or "tagged" or "skewed" or "large" or "hot"))
                throw new InvalidOperationException("Select a known rebalance performance workload.");

            var revision = Environment.GetEnvironmentVariable("SQUIRIX_REBALANCE_REVISION");
            if (string.IsNullOrWhiteSpace(revision))
                throw new InvalidOperationException("Record the measured server revision.");

            var path = Environment.GetEnvironmentVariable("SQUIRIX_DYNAMIC_TEST_RESULTS");
            if (string.IsNullOrWhiteSpace(path))
                throw new InvalidOperationException("Set the rebalance performance results directory.");

            _ = Directory.CreateDirectory(path);
            return new RunSettings(workload, revision, path, string.Equals(workload, "large", StringComparison.Ordinal) ? 64 * 1024 : 256);
        }
    }
}
