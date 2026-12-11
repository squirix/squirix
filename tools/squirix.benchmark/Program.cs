using System;
using System.Globalization;
using System.Net;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Client;
using StackExchange.Redis;

namespace Squirix.Benchmark;

internal static class Program
{
    private const string Usage = "Usage: squirix-bench <endpoint> <cache> <get|set> [operations=10000] [concurrency=16] [--warmup <seconds>]\n" +
        "       squirix-bench <endpoint> <cache> <get|set> --duration <seconds> [--concurrency <count>] [--warmup <seconds>]\n" +
        "Native SDK: tcp:// or https://. RESP: redis:// or rediss:// with an explicit port.";

    private static async Task<int> Main(string[] args)
    {
        if (args is ["--help"])
        {
            await Console.Out.WriteLineAsync(Usage.AsMemory(), CancellationToken.None).ConfigureAwait(false);
            return 0;
        }

        var options = Options.Parse(args);
        if (options == null)
        {
            await Console.Error.WriteLineAsync(Usage.AsMemory(), CancellationToken.None).ConfigureAwait(false);
            return 2;
        }

        using var cancellation = new CancellationTokenSource();
        ConsoleCancelEventHandler interrupt = (_, signal) =>
        {
            signal.Cancel = true;
            _ = cancellation.CancelAsync();
        };
        Console.CancelKeyPress += interrupt;
        try
        {
            var token = Environment.GetEnvironmentVariable("SQUIRIX_BENCH_BEARER_TOKEN");
            var (operations, throughput, p50, p99) = await (options.Resp
                ? MeasureRespAsync(options, token, cancellation.Token)
                : MeasureNativeAsync(options, token, cancellation.Token)).ConfigureAwait(false);
            var report = string.Create(
                CultureInfo.InvariantCulture,
                $"{options.Workload}: {operations} operations, {throughput:F2} ops/s, p50 {p50:F3} ms, p99 {p99:F3} ms");
            await Console.Out.WriteLineAsync(report.AsMemory(), CancellationToken.None).ConfigureAwait(false);
            return 0;
        }
        catch (OperationCanceledException) when (cancellation.IsCancellationRequested)
        {
            await Console.Error.WriteLineAsync("Benchmark canceled.".AsMemory(), CancellationToken.None).ConfigureAwait(false);
            return 130;
        }
        catch (Exception exception)
        {
            await Console.Error.WriteLineAsync(exception.ToString().AsMemory(), CancellationToken.None).ConfigureAwait(false);
            return 1;
        }
        finally
        {
            Console.CancelKeyPress -= interrupt;
        }
    }

    private static async Task<(long Operations, double Throughput, double P50, double P99)> MeasureNativeAsync(
        Options options,
        string? token,
        CancellationToken cancellationToken)
    {
        var client = await SquirixClient.ConnectAsync(
            settings =>
            {
                settings.Endpoints.Add(options.Endpoint);
                if (!string.IsNullOrEmpty(token))
                    settings.BearerTokenProvider = _ => ValueTask.FromResult(token);
            },
            cancellationToken).ConfigureAwait(false);
        await using var lifetime = client.ConfigureAwait(false);
        var cache = await client.GetCacheAsync<string>(options.Cache, cancellationToken).ConfigureAwait(false);
        var expiration = new CacheEntryOptions { Expiration = options.KeyLifetime };
        return await Run.MeasureAsync(options, WriteAsync, ReadAsync, cancellationToken).ConfigureAwait(false);

        Task WriteAsync(string key, CancellationToken ct)
        {
            return cache.SetAsync(key, Run.Payload, expiration, ct);
        }

        async Task ReadAsync(string key, CancellationToken ct)
        {
            var result = await cache.GetValueAsync(key, ct).ConfigureAwait(false);
            if (!result.Found || !string.Equals(result.Value, Run.Payload, StringComparison.Ordinal))
                throw new InvalidOperationException("GET did not return the seeded benchmark value.");
        }
    }

    private static async Task<(long Operations, double Throughput, double P50, double P99)> MeasureRespAsync(
        Options options,
        string? token,
        CancellationToken cancellationToken)
    {
        var endpoint = options.Endpoint;
        var tls = string.Equals(endpoint.Scheme, "rediss", StringComparison.Ordinal);
        var settings = new ConfigurationOptions
        {
            AbortOnConnectFail = true,
            EndPoints = { new DnsEndPoint(endpoint.IdnHost, endpoint.Port) },
            Password = string.IsNullOrEmpty(token) ? null : token,
            Protocol = RedisProtocol.Resp2,
            Ssl = tls,
            SslHost = tls ? endpoint.IdnHost : null,
        };
        var client = await ConnectionMultiplexer.ConnectAsync(settings).ConfigureAwait(false);
        await using var lifetime = client.ConfigureAwait(false);
        var database = client.GetDatabase(0);
        var expiration = options.KeyLifetime;
        return await Run.MeasureAsync(options, WriteAsync, ReadAsync, cancellationToken).ConfigureAwait(false);

        async Task WriteAsync(string key, CancellationToken ct)
        {
            ct.ThrowIfCancellationRequested();
            if (!await database.StringSetAsync(key, Run.Payload, expiration).ConfigureAwait(false))
                throw new InvalidOperationException("RESP SET failed.");
        }

        async Task ReadAsync(string key, CancellationToken ct)
        {
            ct.ThrowIfCancellationRequested();
            var result = await database.StringGetAsync(key).ConfigureAwait(false);
            if (result != (RedisValue)Run.Payload)
                throw new InvalidOperationException("GET did not return the seeded benchmark value.");
        }
    }
}
