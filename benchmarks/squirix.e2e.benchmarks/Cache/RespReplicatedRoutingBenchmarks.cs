using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using BenchmarkDotNet.Attributes;
using Squirix.Server.TestKit.Benchmarks;
using Squirix.Server.TestKit.Hosting;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Networking;
using Squirix.Testing;
using StackExchange.Redis;
using TestClusterNode = Squirix.Server.TestKit.ClusterNode;

namespace Squirix.E2EBenchmarks.Cache;

/// <summary>Measures the real Redis client protocol on a durable RF3 cluster with warmed TLS connections.</summary>
[BenchmarkCategory("e2e", "resp", "replication")]
public class RespReplicatedRoutingBenchmarks : IAsyncDisposable
{
    private const int Keys = 256;
    private const int Operations = 1024;
    private const int Tenants = 16;
    private readonly Dictionary<Uri, ConnectionMultiplexer> _clients = [];
    private readonly double[] _latencies = new double[Operations];
    private readonly ReplicatedRoutingSamples _routes = new();
    private IDatabase? _baseline;
    private TestCluster<ClusterStartOptions>? _cluster;
    private TempDirectory? _directory;
    private long _reads;
    private Func<string, Uri>? _resolve;
    private long _scheduled;
    private bool _tagged;
    private long _writes;

    /// <summary>Gets or sets the number of concurrent clients represented by independent operation loops.</summary>
    [Params(1, 48)]
    public int Clients { get; set; }

    private string RoutingCounters => string.Create(CultureInfo.InvariantCulture, $"requests={_routes.RespRequests} redirects={_routes.RespRedirects} forwards={_routes.Forwards}");

    /// <summary>Reports request latency and physically received requests, then closes the sample.</summary>
    [GlobalCleanup]
    public Task CleanupAsync()
    {
        Array.Sort(_latencies);
        var reads = Interlocked.Read(ref _reads);
        var writes = Interlocked.Read(ref _writes);
        if (reads > 0 && writes > 0)
        {
            Console.WriteLine(
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"// Replicated RESP throughput (Clients={Clients}): p50={Percentile(50):F2} ms p95={Percentile(95):F2} ms p99={Percentile(99):F2} ms operations={reads + writes} reads={reads} writes={writes} {RoutingCounters}"));
        }

        return ReleaseAsync();
    }

    /// <summary>Starts a fresh sample for the next workload invocation.</summary>
    [IterationSetup]
    public void ClearLatencies() => Array.Clear(_latencies);

    /// <summary>Measures equal shares of acknowledged writes and successful reads with the same key distribution.</summary>
    [Benchmark(OperationsPerInvoke = Operations)]
    public Task ReadAndWriteAsync()
    {
        var tasks = new Task[Clients];
        for (var client = 0; client < tasks.Length; client++)
            tasks[client] = RunClientAsync(client);

        return Task.WhenAll(tasks);
    }

    /// <summary>Creates the durable group logs and warms the Redis client's topology and TLS connections.</summary>
    [GlobalSetup]
    public async Task SetupAsync()
    {
        _tagged = string.Equals(Environment.GetEnvironmentVariable("SQUIRIX_BENCH_KEY_FORMAT"), "tagged", StringComparison.Ordinal);
        _directory = new TempDirectory("squirix-resp-rf3-benchmark");
        using var a = ListenPortPool.EndToEndBenchmarks.HoldPort();
        using var b = ListenPortPool.EndToEndBenchmarks.HoldPort();
        using var c = ListenPortPool.EndToEndBenchmarks.HoldPort();
        TestClusterNode[] nodes = [new("nodeA", a.HttpUri), new("nodeB", b.HttpUri), new("nodeC", c.HttpUri)];
        var dynamic = !string.Equals(Environment.GetEnvironmentVariable("SQUIRIX_BENCH_CLUSTER_MODE"), "quorum-static", StringComparison.Ordinal);
        _cluster = BuildCluster(nodes, dynamic);
        try
        {
            _ = await _cluster.StartAllAsync(StartOptions, cancellationToken: CancellationToken.None).ConfigureAwait(false);
            if (dynamic)
                _resolve = await DynamicTopologyProbe.Routing.CaptureRoutingAsync(a.HttpUri, nodes.Length, CancellationToken.None).ConfigureAwait(false);
            else
                await WaitForLeadersAsync(_cluster).ConfigureAwait(false);

            foreach (var node in nodes)
            {
                var address = _cluster[node.NodeId].GetRespUri() ?? ThrowNoRespListener();
                _clients.Add(node.Uri, await ConnectionMultiplexer.ConnectAsync(RedisOptions(address)).ConfigureAwait(false));
                if (dynamic)
                    continue;
                _baseline = _clients[node.Uri].GetDatabase();
                break;
            }

            await WarmKeysAsync().ConfigureAwait(false);
            _routes.Start();
        }
        catch
        {
            await ReplicaStatusDiagnostics.WriteAsync(_cluster).ConfigureAwait(false);
            await ReleaseAsync().ConfigureAwait(false);
            throw;
        }
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        await ReleaseAsync().ConfigureAwait(false);
        GC.SuppressFinalize(this);
    }

    private static TestCluster<ClusterStartOptions> BuildCluster(TestClusterNode[] nodes, bool dynamic)
    {
        if (!dynamic)
            return TestCluster<ClusterStartOptions>.Create(nodes);
        var resp = new Uri[nodes.Length];
        for (var i = 0; i < resp.Length; i++)
        {
            using var reservation = ListenPortPool.EndToEndBenchmarks.HoldPort();
            resp[i] = new UriBuilder(reservation.HttpUri) { Scheme = "rediss" }.Uri;
        }

        return TestCluster<ClusterStartOptions>.CreateDynamic(nodes, resp);
    }

    private static ConfigurationOptions RedisOptions(Uri endpoint)
    {
        var options = new ConfigurationOptions
        {
            Ssl = true,
            SslHost = "localhost",
            AbortOnConnectFail = true,
            Protocol = RedisProtocol.Resp3,
        };
        options.EndPoints.Add(endpoint.Host, endpoint.Port);
        if (LoopbackHttp.CreateTlsOptions().RemoteCertificateValidationCallback is { } validate)
            options.CertificateValidation += validate;

        return options;
    }

    private static Uri ThrowNoRespListener() => throw new InvalidDataException("RESP listener did not start.");

    private static async Task WaitForLeadersAsync(TestCluster<ClusterStartOptions> cluster)
    {
        var probe = new ClusterLeaderProbe<ClusterStartOptions>(cluster);
        string[] members = ["nodeA", "nodeB", "nodeC"];
        foreach (var group in members)
            _ = await probe.WaitForStableLeaderAsync(group, members, TimeSpan.FromSeconds(30), CancellationToken.None).ConfigureAwait(false);
    }

    private string Key(int index) =>
        _tagged
            ? string.Create(CultureInfo.InvariantCulture, $"{{tenant-{index % Tenants}}}resp-bench-{index}")
            : string.Create(CultureInfo.InvariantCulture, $"resp-bench-{index}");

    private double Percentile(int percent) => _latencies[(((_latencies.Length * percent) + 99) / 100) - 1];

    private async Task ReleaseAsync()
    {
        _routes.Dispose();
        foreach (var client in _clients.Values)
            await client.DisposeAsync().ConfigureAwait(false);
        _clients.Clear();
        _baseline = null;
        _resolve = null;

        if (_cluster != null)
            await _cluster.DisposeAsync().ConfigureAwait(false);
        _cluster = null;
        _directory?.Dispose();
        _directory = null;
    }

    private async Task RunClientAsync(int client)
    {
        for (var i = client; i < Operations; i += Clients)
        {
            var start = Stopwatch.GetTimestamp();
            var sequence = Interlocked.Increment(ref _scheduled);
            var key = Key(int.CreateTruncating((sequence / 2) % Keys));
            var data = _baseline ?? _clients[_resolve!(key)].GetDatabase();
            if ((sequence & 1) == 0)
            {
                if (!await data.StringSetAsync(key, "confirmed").ConfigureAwait(false))
                    throw new InvalidDataException("The measured write did not reach a quorum.");

                _ = Interlocked.Increment(ref _writes);
            }
            else
            {
                if (!string.Equals((await data.StringGetAsync(key).ConfigureAwait(false)).ToString(), "confirmed", StringComparison.Ordinal))
                    throw new InvalidDataException("A measured read did not see its warmed value.");

                _ = Interlocked.Increment(ref _reads);
            }

            _latencies[i] = Stopwatch.GetElapsedTime(start).TotalMilliseconds;
        }
    }

    private ClusterStartOptions StartOptions(string node) => new()
    {
        ReplicaCount = 3,
        EnableResp = true,
        AutomaticFailoverEnabled = true,
        QuorumReadsEnabled = true,
        MetricsEnabled = true,
        DataDir = PathKit.Combine(_directory!, node),
    };

    private async Task WarmKeysAsync()
    {
        using var ready = new CancellationTokenSource(TimeSpan.FromSeconds(35), TimeProvider.System);
        for (var i = 0; i < Keys; i++)
        {
            var key = Key(i);
            var data = _baseline ?? _clients[_resolve!(key)].GetDatabase();
            while (true)
            {
                try
                {
                    _ = await data.StringGetAsync(key).WaitAsync(ready.Token).ConfigureAwait(false);
                    break;
                }
                catch (RedisServerException error) when (error.Message.StartsWith("TRYAGAIN ", StringComparison.Ordinal))
                {
                    await Task.Delay(TimeSpan.FromMilliseconds(100), TimeProvider.System, ready.Token).ConfigureAwait(false);
                }
            }

            if (!await data.StringSetAsync(key, "confirmed").WaitAsync(ready.Token).ConfigureAwait(false))
                throw new InvalidDataException("The warm-up write did not reach a quorum.");
        }
    }
}
