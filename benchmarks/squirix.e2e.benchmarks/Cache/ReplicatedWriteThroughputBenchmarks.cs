using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using BenchmarkDotNet.Attributes;
using Squirix.E2EBenchmarks.Fixtures;
using Squirix.E2EBenchmarks.Support.Client;
using Squirix.E2EBenchmarks.Support.Harness;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Benchmarks;
using Squirix.Server.TestKit.Hosting;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Networking;
using Squirix.Testing;

namespace Squirix.E2EBenchmarks.Cache;

/// <summary>
///     End-to-end replicated write throughput over a three-node RF=3 cluster with many concurrent clients. The mix is 70 percent string sets,
///     15 percent JSON sets, and 15 percent gets. Operations per second come from the benchmark mean; the latency percentiles and the flushes of the
///     group logs per write, and the average commit batch size are printed when the run ends.
/// </summary>
/// <remarks>
///     Every write uses a key of its own, so no two concurrent writes meet on a key: this is the best case for batching, with no key contention that would end
///     a batch early. The latency percentiles cover the last <see cref="LatencyIterations" /> iterations, which are workload iterations whatever the
///     pilot and warmup stages ran. The batch size sums the commit rounds of the committers of the groups the nodes lead when the run starts and when it
///     ends. A group that changes its leader during the run loses the rounds of its old leader, so the figure is exact only for a run without a leader change;
///     a drop of the total is printed as n/a, and a change that keeps the total growing cannot be told apart.
/// </remarks>
[BenchmarkCategory("e2e", "replication", "write")]
public class ReplicatedWriteThroughputBenchmarks : IAsyncDisposable
{
    private const int MixPeriod = 20;
    private const int StringSetShare = 14;
    private const int JsonSetShare = 17;
    private const int SeededKeys = 256;
    private const int TotalOperations = 2048;
    private const int LatencyIterations = 3;
    private const int SeedParallelism = 32;
    private const int P50Percent = 50;
    private const int P95Percent = 95;
    private const int TaggedTenants = 16;
    private const int P99Percent = 99;
    private const int PercentBase = 100;

    private readonly Queue<double[]> _latenciesMs = new();
    private readonly ReplicatedRoutingSamples _routing = new();
    private E2EBenchmarkClientLease? _client;
    private TestCluster<ClusterStartOptions>? _cluster;
    private long _counter;
    private bool _quorum;
    private bool _tagged;
    private TempDirectory? _dir;
    private long _flushesAtStart;
    private (long Rounds, long Entries) _roundsAtStart;
    private double[][] _iterationLatenciesMs = [];
    private ICache<BenchmarkUserProfile>? _profiles;
    private ICache<string>? _strings;
    private long _writes;

    /// <summary>Gets the eviction modes for the existing suite or for the matched routing measurements.</summary>
    public static IReadOnlyList<string> EvictionModes => string.Equals(Environment.GetEnvironmentVariable("SQUIRIX_BENCH_ROUTING_ONLY"), "1", StringComparison.Ordinal)
        ? ["default"]
        : ["default", "bounded", "memory"];

    /// <summary>Gets or sets the eviction mode exercised by the workload.</summary>
    [ParamsSource(nameof(EvictionModes))]
    public string Eviction { get; set; } = "default";

    /// <summary>Gets or sets the number of concurrent clients; each runs its share of the operations one after another.</summary>
    [Params(1, 48, 256)]
    public int Clients { get; set; }

    /// <summary>Stops the benchmark cluster and prints the latency percentiles and the flushes per write of the whole run.</summary>
    /// <returns>A task that completes after cleanup.</returns>
    [GlobalCleanup]
    public async Task CleanupAsync()
    {
        PrintReport();
        PrintIdempotency("run end");
        try
        {
            await DisposeClusterAsync().ConfigureAwait(false);
        }
        catch (AggregateException failure)
        {
            await Console.Error.WriteLineAsync(failure.ToString().AsMemory(), CancellationToken.None).ConfigureAwait(false);
            throw;
        }
    }

    /// <summary>Keeps the latencies of the finished iteration; only the last few iterations, which the workload stage ends with, are reported.</summary>
    [IterationCleanup]
    public void CollectLatencies()
    {
        var all = new double[TotalOperations];
        var offset = 0;
        foreach (var samples in _iterationLatenciesMs)
        {
            samples.CopyTo(all, offset);
            offset += samples.Length;
        }

        var sorted = new double[all.Length];
        all.CopyTo(sorted, 0);
        Array.Sort(sorted);
        PrintIdempotency($"iteration p99={Percentile(sorted, P99Percent):F1} ms");
        _latenciesMs.Enqueue(all);
        while (_latenciesMs.Count > LatencyIterations)
            _ = _latenciesMs.Dequeue();
    }

    /// <summary>Runs the mixed workload from all clients and waits until every operation has completed.</summary>
    /// <returns>A task that completes when the workload has finished.</returns>
    [Benchmark(OperationsPerInvoke = TotalOperations)]
    [BenchmarkCategory("write")]
    public async Task MixedReplicatedWorkloadAsync()
    {
        var workers = new Task[Clients];
        for (var client = 0; client < workers.Length; client++)
            workers[client] = RunClientAsync(client, OperationsOf(client));

        await Task.WhenAll(workers).ConfigureAwait(false);
    }

    /// <summary>Allocates the latency slots of the next iteration.</summary>
    [IterationSetup]
    public void PrepareIteration()
    {
        _iterationLatenciesMs = new double[Clients][];
        for (var i = 0; i < _iterationLatenciesMs.Length; i++)
            _iterationLatenciesMs[i] = new double[OperationsOf(i)];
    }

    /// <summary>Starts a three-node RF=3 cluster, opens the public client, and seeds the keys the gets read.</summary>
    /// <returns>A task that completes when the cluster is ready.</returns>
    [GlobalSetup]
    public async Task SetupAsync()
    {
        using var heldA = ListenPortPool.EndToEndBenchmarks.HoldPort();
        using var heldB = ListenPortPool.EndToEndBenchmarks.HoldPort();
        using var heldC = ListenPortPool.EndToEndBenchmarks.HoldPort();
        var mode = Environment.GetEnvironmentVariable("SQUIRIX_BENCH_CLUSTER_MODE");
        var dynamic = string.Equals(mode, "dynamic", StringComparison.Ordinal);
        _quorum = dynamic || string.Equals(mode, "quorum-static", StringComparison.Ordinal);
        _tagged = string.Equals(Environment.GetEnvironmentVariable("SQUIRIX_BENCH_KEY_FORMAT"), "tagged", StringComparison.Ordinal);
        _dir = new TempDirectory("squirix-e2e-replica-write-throughput");
        ClusterNode[] topology = [new("nodeA", heldA.HttpUri), new("nodeB", heldB.HttpUri), new("nodeC", heldC.HttpUri)];
        try
        {
            _cluster = dynamic ? CreateDynamic(topology) : TestCluster<ClusterStartOptions>.Create(topology);
            _ = await _cluster.StartAllAsync(StartOptions, cancellationToken: CancellationToken.None).ConfigureAwait(false);
            if (dynamic)
            {
                await DynamicTopologyProbe.WaitForServingGroupsAsync(heldA.HttpUri, 3, CancellationToken.None).ConfigureAwait(false);
            }
            else if (_quorum)
            {
                var probe = new ClusterLeaderProbe<ClusterStartOptions>(_cluster);
                string[] members = ["nodeA", "nodeB", "nodeC"];
                foreach (var group in members)
                    _ = await probe.WaitForStableLeaderAsync(group, members, TimeSpan.FromSeconds(30), CancellationToken.None).ConfigureAwait(false);
            }

            _client = await E2EBenchmarkClientLease.ConnectAsync(heldA.HttpUri, CancellationToken.None, dynamic).ConfigureAwait(false);
            _strings = await _client.Client.GetCacheAsync<string>("write-throughput-strings", CancellationToken.None).ConfigureAwait(false);
            _profiles = await _client.Client.GetCacheAsync<BenchmarkUserProfile>("write-throughput-profiles", CancellationToken.None).ConfigureAwait(false);
            await SeedAsync().ConfigureAwait(false);
            _routing.Start();
            _flushesAtStart = GroupLogFlushReads.Total(_cluster);
            _roundsAtStart = ReplicaCommitBatchReads.Totals(_cluster);
        }
        catch
        {
            if (_quorum)
                await ReplicaStatusDiagnostics.WriteAsync(_cluster).ConfigureAwait(false);

            await DisposeClusterAsync().ConfigureAwait(false);
            throw;
        }
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        await DisposeClusterAsync().ConfigureAwait(false);
        GC.SuppressFinalize(this);
    }

    private static double Percentile(ReadOnlySpan<double> sorted, int percent) => sorted[(((sorted.Length * percent) + PercentBase - 1) / PercentBase) - 1];

    private static TestCluster<ClusterStartOptions> CreateDynamic(ClusterNode[] topology)
    {
        var resp = new Uri[topology.Length];
        for (var i = 0; i < resp.Length; i++)
        {
            using var port = ListenPortPool.EndToEndBenchmarks.HoldPort();
            resp[i] = new UriBuilder(port.HttpUri) { Scheme = "rediss" }.Uri;
        }

        return TestCluster<ClusterStartOptions>.CreateDynamic(topology, resp);
    }

    private string SeededKey(long index) => FormatKey("seed-", index % SeededKeys);

    private string FormatKey(string prefix, long sequence) =>
        !_tagged
            ? string.Create(CultureInfo.InvariantCulture, $"{prefix}{sequence}")
            : string.Create(CultureInfo.InvariantCulture, $"{{tenant-{sequence % TaggedTenants}}}{prefix}{sequence}");

    /// <summary>Splits the operations of an iteration over the clients so that all of them run: the first clients take one more when the split is uneven.</summary>
    /// <param name="client">The client index.</param>
    /// <returns>The number of operations the client runs.</returns>
    private int OperationsOf(int client) => (TotalOperations / Clients) + (client < TotalOperations % Clients ? 1 : 0);

    private async Task DisposeClusterAsync()
    {
        _routing.Dispose();
        if (_client != null)
            await _client.DisposeAsync().ConfigureAwait(false);
        _client = null;
        _strings = null;
        _profiles = null;

        if (_cluster != null)
            await _cluster.DisposeAsync().ConfigureAwait(false);
        _cluster = null;

        _dir?.Dispose();
        _dir = null;
    }

    private async Task ExecuteAsync(long sequence)
    {
        var slot = int.CreateTruncating(sequence % MixPeriod);
        if (slot >= JsonSetShare)
        {
            _ = await _strings!.GetValueAsync(SeededKey(sequence), CancellationToken.None).ConfigureAwait(false);
            return;
        }

        var key = FormatKey("wt-", sequence);
        _ = Interlocked.Increment(ref _writes);
        if (slot < StringSetShare)
            await _strings!.SetAsync(key, "v", cancellationToken: CancellationToken.None).ConfigureAwait(false);
        else
            await _profiles!.SetAsync(key, E2EBenchmarkDataFactory.CreateUserProfile(int.CreateTruncating(sequence % int.MaxValue)), cancellationToken: CancellationToken.None).ConfigureAwait(false);
    }

    /// <summary>Prints the group idempotency counters: the new operations refused for capacity, the outcomes given up to make room, and the bytes the outcomes are charged.</summary>
    /// <param name="stage">What the line follows.</param>
    private void PrintIdempotency(string stage)
    {
        if (_cluster == null)
            return;

        var (evictions, outcomeBytes) = GroupIdempotencyReads.Totals(_cluster);
        Console.WriteLine(
            string.Create(
                CultureInfo.InvariantCulture,
                $"// Group idempotency ({stage}, Clients={Clients}): capacityRefusals={_routing.Refusals} capacityEvictions={evictions} outcomeBytes={outcomeBytes}"));
    }

    private void PrintReport()
    {
        if (_latenciesMs.Count == 0 || _cluster == null)
            return;

        var samples = new double[_latenciesMs.Count * TotalOperations];
        var offset = 0;
        foreach (var iteration in _latenciesMs)
        {
            iteration.CopyTo(samples, offset);
            offset += iteration.Length;
        }

        Array.Sort(samples);
        var flushes = GroupLogFlushReads.Total(_cluster) - _flushesAtStart;
        var writes = Interlocked.Read(ref _writes);
        var (rounds, entries) = ReplicaCommitBatchReads.Totals(_cluster);
        var batchSize = rounds > _roundsAtStart.Rounds && entries >= _roundsAtStart.Entries
            ? (double.CreateChecked(entries - _roundsAtStart.Entries) / double.CreateChecked(rounds - _roundsAtStart.Rounds)).ToString("F2", CultureInfo.InvariantCulture)
            : "n/a";
        Console.WriteLine(
            string.Create(
                CultureInfo.InvariantCulture,
                $"// Replicated write throughput (Clients={Clients}): latencySamples={samples.Length} writes={writes} p50={Percentile(samples, P50Percent):F2} ms p95={Percentile(samples, P95Percent):F2} ms p99={Percentile(samples, P99Percent):F2} ms flushes={flushes} flushesPerWrite={double.CreateChecked(flushes) / double.CreateChecked(Math.Max(1L, writes)):F2} averageBatchSize={batchSize} operations={Interlocked.Read(ref _counter)} directRequests={_routing.Direct} forwards={_routing.Forwards}"));
    }

    private async Task RunClientAsync(int client, int operations)
    {
        await Task.Yield();
        var samples = _iterationLatenciesMs[client];
        for (var i = 0; i < operations; i++)
        {
            var sequence = Interlocked.Increment(ref _counter);
            var start = Stopwatch.GetTimestamp();
            await ExecuteAsync(sequence).ConfigureAwait(false);
            samples[i] = Stopwatch.GetElapsedTime(start).TotalMilliseconds;
        }
    }

    private async Task SeedAsync()
    {
        var batch = new Task[SeedParallelism];
        for (var start = 0; start < SeededKeys; start += SeedParallelism)
        {
            for (var i = 0; i < batch.Length; i++)
                batch[i] = _strings!.SetAsync(SeededKey(start + i), "v", cancellationToken: CancellationToken.None);

            await Task.WhenAll(batch).ConfigureAwait(false);
        }
    }

    private ClusterStartOptions StartOptions(string node) => new()
    {
        ReplicaCount = 3,
        AutomaticFailoverEnabled = _quorum,
        QuorumReadsEnabled = _quorum,
        MetricsEnabled = _quorum,
        EvictionBudgetBytes = string.Equals(Eviction, "memory", StringComparison.Ordinal) ? 2 * 1024 * 1024 : null,
        ServicesConfigure = string.Equals(Eviction, "bounded", StringComparison.Ordinal) ? static services => services.UseLruCapacity(64) : null,
        DataDir = PathKit.Combine(_dir!, node),
    };
}
