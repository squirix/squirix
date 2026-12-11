using System;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Client;

namespace Squirix.Benchmark;

internal static class Program
{
    private const string Usage = "Usage: squirix-bench <tcp-or-https-endpoint> <cache> <get|set> [operations=10000] [concurrency=16]";

    private static async Task<int> Main(string[] args)
    {
        if (args is ["--help"])
        {
            await Console.Out.WriteLineAsync(Usage.AsMemory(), CancellationToken.None).ConfigureAwait(false);
            return 0;
        }

        if (args.Length is < 3 or > 5 ||
            !Uri.TryCreate(args[0], UriKind.Absolute, out var endpoint) ||
            endpoint.Scheme is not ("tcp" or "https") || endpoint.Port <= 0 || string.IsNullOrEmpty(endpoint.Host) ||
            string.IsNullOrWhiteSpace(args[1]) || args[2] is not ("get" or "set") ||
            !TryReadCount(args, 3, 10_000, 1_000_000, out var operations) ||
            !TryReadCount(args, 4, 16, 256, out var concurrency))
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
            var client = await SquirixClient.ConnectAsync(
                options =>
                {
                    options.Endpoints.Add(endpoint);
                    if (!string.IsNullOrEmpty(token))
                        options.BearerTokenProvider = _ => ValueTask.FromResult(token);
                },
                cancellation.Token).ConfigureAwait(false);
            await using var lifetime = client.ConfigureAwait(false);
            var cache = await client.GetCacheAsync<string>(args[1], cancellation.Token).ConfigureAwait(false);
            var read = string.Equals(args[2], "get", StringComparison.Ordinal);
            var (throughput, p50, p99) = await Run.MeasureAsync(cache, read, operations, Math.Min(concurrency, operations), cancellation.Token)
                .ConfigureAwait(false);
            var report = string.Create(
                CultureInfo.InvariantCulture,
                $"{args[2]}: {operations} operations, {throughput:F2} ops/s, p50 {p50:F3} ms, p99 {p99:F3} ms");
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

    private static bool TryReadCount(string[] args, int index, int defaultValue, int maximum, out int value)
    {
        value = defaultValue;
        return args.Length <= index ||
            (int.TryParse(args[index], NumberStyles.None, CultureInfo.InvariantCulture, out value) && value > 0 && value <= maximum);
    }
}
