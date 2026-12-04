using System;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using BenchmarkDotNet.Attributes;
#if !SQUIRIX_RESP_BASELINE
using Squirix.Server.TestKit.Benchmarks;
#endif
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
#if SQUIRIX_RESP_BASELINE
    private const string RoutingCounters = "routingCounters=unavailable";
#endif
    private const int Operations = 1024;
    private const int Tenants = 16;
    private const int Keys = 256;
    private readonly double[] _latencies = new double[Operations];
    private readonly ReplicatedRoutingSamples _routes = new();
    private TestCluster<ClusterStartOptions>? _cluster;
    private ConnectionMultiplexer? _client;
    private IDatabase? _data;
    private TempDirectory? _directory;
    private bool _tagged;
    private long _operations;

    /// <summary>Gets or sets the number of concurrent clients represented by independent operation loops.</summary>
    [Params(1, 48)]
    public int Clients { get; set; }

#if !SQUIRIX_RESP_BASELINE
    private string RoutingCounters =>
        string.Create(CultureInfo.InvariantCulture, $"requests={_routes.RespRequests} redirects={_routes.RespRedirects} forwards={_routes.Forwards}");
#endif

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
        _cluster = BuildCluster(nodes);
        try
        {
            _ = await _cluster.StartAllAsync(StartOptions, cancellationToken: CancellationToken.None).ConfigureAwait(false);
            await WaitForLeadersAsync(_cluster, a.HttpUri).ConfigureAwait(false);
            var address = _cluster["nodeA"].GetRespUri() ?? ThrowNoRespListener();
            _client = await ConnectionMultiplexer.ConnectAsync(RedisOptions(address)).ConfigureAwait(false);
            _data = _client.GetDatabase();
            for (var i = 0; i < Keys; i++)
            {
                if (!await _data.StringSetAsync(Key(i), "confirmed").ConfigureAwait(false))
                    throw new InvalidDataException("The warm-up write did not reach a quorum.");
            }

            _routes.Start();
        }
        catch
        {
#if !SQUIRIX_RESP_BASELINE
            await ReplicaStatusDiagnostics.WriteAsync(_cluster).ConfigureAwait(false);
#endif
            await ReleaseAsync().ConfigureAwait(false);
            throw;
        }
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

    /// <summary>Reports request latency and physically received requests, then closes the sample.</summary>
    [GlobalCleanup]
    public async Task CleanupAsync()
    {
        Array.Sort(_latencies);
        if (_operations > 0)
        {
            Console.WriteLine(string.Create(
                CultureInfo.InvariantCulture,
                $"// Replicated RESP throughput (Clients={Clients}): p50={Percentile(50):F2} ms p95={Percentile(95):F2} ms p99={Percentile(99):F2} ms operations={Interlocked.Read(ref _operations)} {RoutingCounters}"));
        }

        await ReleaseAsync().ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        await ReleaseAsync().ConfigureAwait(false);
        GC.SuppressFinalize(this);
    }

    private static TestCluster<ClusterStartOptions> BuildCluster(TestClusterNode[] nodes)
    {
#if SQUIRIX_RESP_BASELINE
        return TestCluster<ClusterStartOptions>.Create(nodes);
#else
        var resp = new Uri[nodes.Length];
        for (var i = 0; i < resp.Length; i++)
        {
            using var reservation = ListenPortPool.EndToEndBenchmarks.HoldPort();
            resp[i] = new UriBuilder(reservation.HttpUri) { Scheme = "rediss" }.Uri;
        }

        return TestCluster<ClusterStartOptions>.CreateDynamic(nodes, resp);
#endif
    }

#if SQUIRIX_RESP_BASELINE
    private static async Task WaitForLeadersAsync(TestCluster<ClusterStartOptions> cluster, Uri seed)
    {
        _ = seed;
        var probe = new ClusterLeaderProbe<ClusterStartOptions>(cluster);
        string[] members = ["nodeA", "nodeB", "nodeC"];
        foreach (var group in members)
            _ = await probe.WaitForStableLeaderAsync(group, members, TimeSpan.FromSeconds(30), CancellationToken.None).ConfigureAwait(false);
    }
#else
    private static Task WaitForLeadersAsync(TestCluster<ClusterStartOptions> cluster, Uri seed) =>
        DynamicTopologyProbe.WaitForServingGroupsAsync(seed, cluster.StartedCount, CancellationToken.None);
#endif

    private static Uri ThrowNoRespListener() => throw new InvalidDataException("RESP listener did not start.");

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

    private string Key(int index) =>
        _tagged
            ? string.Create(CultureInfo.InvariantCulture, $"{{tenant-{index % Tenants}}}resp-bench-{index}")
            : string.Create(CultureInfo.InvariantCulture, $"resp-bench-{index}");

    private double Percentile(int percent) => _latencies[(((_latencies.Length * percent) + 99) / 100) - 1];

    private async Task RunClientAsync(int client)
    {
        for (var i = client; i < Operations; i += Clients)
        {
            var start = Stopwatch.GetTimestamp();
            var data = _data!;
            var sequence = Interlocked.Increment(ref _operations);
            var key = Key(int.CreateTruncating((sequence / 2) % Keys));
            if ((sequence & 1) == 0)
            {
                if (!await data.StringSetAsync(key, "confirmed").ConfigureAwait(false))
                    throw new InvalidDataException("The measured write did not reach a quorum.");
            }
            else if (!string.Equals((await data.StringGetAsync(key).ConfigureAwait(false)).ToString(), "confirmed", StringComparison.Ordinal))
            {
                throw new InvalidDataException("A measured read did not see its warmed value.");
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

    private async Task ReleaseAsync()
    {
        _routes.Dispose();
        if (_client != null)
            await _client.DisposeAsync().ConfigureAwait(false);
        _client = null;
        _data = null;

        if (_cluster != null)
            await _cluster.DisposeAsync().ConfigureAwait(false);
        _cluster = null;
        _directory?.Dispose();
        _directory = null;
    }
}
