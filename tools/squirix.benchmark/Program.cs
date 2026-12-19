using System;
using System.Globalization;
using System.IO;
using System.Net;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Client;
using StackExchange.Redis;

namespace Squirix.Benchmark;

internal static class Program
{
    private const string Usage = "Usage: squirix-bench <endpoint> <cache> <get|set> [operations=10000] [concurrency=16] [--warmup <seconds>]\n" +
                                 "       squirix-bench <endpoint> <cache> <get|set> --duration <seconds> [--concurrency <count>] [--warmup <seconds>]\n" +
                                 "Output: --format text (default) or --format json.\n" + "        --output <path> writes the report to a new file instead of stdout.\n" +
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

        void Interrupt(object? o, ConsoleCancelEventArgs signal)
        {
            signal.Cancel = true;
            _ = cancellation.CancelAsync();
        }

        Console.CancelKeyPress += Interrupt;
        try
        {
            var token = Environment.GetEnvironmentVariable("SQUIRIX_BENCH_BEARER_TOKEN");
            var (operations, elapsed, p50, p99) = await (options.Resp
                ? MeasureRespAsync(options, token, cancellation.Token)
                : MeasureNativeAsync(options, token, cancellation.Token)).ConfigureAwait(false);
            var throughput = operations / elapsed.TotalSeconds;
            var output = options.Json
                ? FormatJson(options, operations, elapsed, throughput, p50, p99)
                : string.Create(CultureInfo.InvariantCulture, $"{options.Workload}: {operations} operations, {throughput:F2} ops/s, p50 {p50:F3} ms, p99 {p99:F3} ms");
            if (options.OutputPath is { } path)
                await WriteReportAsync(path, output, cancellation.Token).ConfigureAwait(false);
            else
                await Console.Out.WriteLineAsync(output.AsMemory(), CancellationToken.None).ConfigureAwait(false);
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
            Console.CancelKeyPress -= Interrupt;
        }
    }

    private static async Task WriteReportAsync(string path, string output, CancellationToken cancellationToken)
    {
        var destination = Path.GetFullPath(path);
        if (Path.GetDirectoryName(destination) is not { Length: > 0 } directory)
            throw new IOException("The output path must name a file.");

        var temporary = Path.Join(directory, $".squirix-bench-{Guid.NewGuid():N}.tmp");
        try
        {
            await File.WriteAllTextAsync(temporary, output + Environment.NewLine, cancellationToken).ConfigureAwait(false);
            cancellationToken.ThrowIfCancellationRequested();
            File.Move(temporary, destination);
        }
        catch (Exception exception) when (exception is IOException or UnauthorizedAccessException)
        {
            throw new IOException($"Could not write the benchmark report to '{destination}'.", exception);
        }
        finally
        {
            File.Delete(temporary);
        }
    }

    private static string FormatJson(Options options, long operations, TimeSpan elapsed, double throughput, double p50, double p99)
    {
        var timed = options.Duration > TimeSpan.Zero;
        var scheme = options.Endpoint.Scheme;
        var tls = string.Equals(scheme, "https", StringComparison.Ordinal) || string.Equals(scheme, "rediss", StringComparison.Ordinal);
        var protocol = options.Resp ? "resp" : "sdk";
        var report = new Report(
            1,
            protocol,
            tls,
            options.Workload,
            options.WorkerCount,
            options.Warmup.TotalSeconds,
            timed ? options.Duration.TotalSeconds : null,
            timed ? null : options.Operations,
            elapsed.TotalSeconds,
            operations,
            throughput,
            p50,
            p99);
        return JsonSerializer.Serialize(report, ReportJsonContext.Default.Report);
    }

    private static async Task<(long Operations, TimeSpan Elapsed, double P50, double P99)> MeasureNativeAsync(Options options, string? token, CancellationToken cancellationToken)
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

    private static async Task<(long Operations, TimeSpan Elapsed, double P50, double P99)> MeasureRespAsync(Options options, string? token, CancellationToken cancellationToken)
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
