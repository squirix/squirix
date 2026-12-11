using System;
using System.Diagnostics;
using System.Globalization;
using System.Numerics;
using System.Threading;
using System.Threading.Tasks;

namespace Squirix.Benchmark;

internal static class Run
{
    private const int Subdivisions = 32;

    internal static string Payload { get; } = new('x', 256);

    internal static async Task<(long Operations, double Throughput, double P50, double P99)> MeasureAsync(
        Options options,
        Func<string, CancellationToken, Task> writeAsync,
        Func<string, CancellationToken, Task> readAsync,
        CancellationToken cancellationToken)
    {
        var timed = options.Duration > TimeSpan.Zero;
        var concurrency = timed ? options.Concurrency : Math.Min(options.Concurrency, options.Operations);
        var keys = new string[concurrency];
        var prefix = options.Resp ? $"squirix-bench-{options.Cache}-{Guid.NewGuid():N}" : $"squirix-bench-{Guid.NewGuid():N}";
        for (var worker = 0; worker < keys.Length; worker++)
        {
            keys[worker] = string.Create(CultureInfo.InvariantCulture, $"{prefix}-{worker}");
            await writeAsync(keys[worker], cancellationToken).ConfigureAwait(false);
        }

        using var runCancellation = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var operation = options.Read ? readAsync : writeAsync;
        var workers = new Task[concurrency];
        if (options.Warmup > TimeSpan.Zero)
            _ = await RunPhaseAsync(options.Warmup, null).ConfigureAwait(false);

        var histograms = new long[concurrency][];
        for (var worker = 0; worker < concurrency; worker++)
            histograms[worker] = new long[64 * Subdivisions];

        var elapsed = await RunPhaseAsync(options.Duration, histograms).ConfigureAwait(false);
        var combined = histograms[0];
        for (var worker = 1; worker < concurrency; worker++)
        {
            var source = histograms[worker];
            for (var bucket = 0; bucket < source.Length; bucket++)
                combined[bucket] += source[bucket];
        }

        long operations = 0;
        foreach (var count in combined)
            operations += count;

        return operations > 0
            ? (operations, operations / elapsed.TotalSeconds, Percentile(combined, operations, 50), Percentile(combined, operations, 99))
            : throw new InvalidOperationException("The measurement phase completed without any operations.");

        async Task<TimeSpan> RunPhaseAsync(TimeSpan duration, long[][]? samples)
        {
            var started = Stopwatch.GetTimestamp();
            for (var worker = 0; worker < workers.Length; worker++)
                workers[worker] = RunWorkerAsync(worker, started, duration, samples?[worker]);

            await Task.WhenAll(workers).ConfigureAwait(false);
            cancellationToken.ThrowIfCancellationRequested();
            return Stopwatch.GetElapsedTime(started);
        }

        async Task RunWorkerAsync(int worker, long started, TimeSpan duration, long[]? samples)
        {
            await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);
            var key = keys[worker];
            var ct = runCancellation.Token;
            var timedPhase = duration > TimeSpan.Zero;
            try
            {
                for (long index = worker; timedPhase ? Stopwatch.GetElapsedTime(started) < duration : index < options.Operations; index += concurrency)
                {
                    ct.ThrowIfCancellationRequested();
                    var operationStarted = Stopwatch.GetTimestamp();
                    await operation(key, ct).ConfigureAwait(false);
                    if (samples != null)
                        samples[Bucket(Stopwatch.GetElapsedTime(operationStarted).Ticks)]++;
                }
            }
            catch
            {
                await runCancellation.CancelAsync().ConfigureAwait(false);
                throw;
            }
        }
    }

    private static int Bucket(long ticks)
    {
        // Split each power-of-two latency range into 32 buckets to bound memory in timed runs.
        var shift = Math.Max(0, BitOperations.Log2(ulong.CreateChecked(ticks)) - 5);
        return (shift * Subdivisions) + int.CreateChecked(ticks >> shift);
    }

    private static double Percentile(long[] samples, long operations, int percentile)
    {
        var rank = ((operations * percentile) + 99) / 100;
        for (var bucket = 0; bucket < samples.Length; bucket++)
        {
            rank -= samples[bucket];
            if (rank <= 0)
            {
                var shift = Math.Max(0, (bucket / Subdivisions) - 1);
                var lower = long.CreateChecked(bucket - (shift * Subdivisions)) << shift;
                return TimeSpan.FromTicks(lower + ((1L << shift) - 1)).TotalMilliseconds;
            }
        }

        throw new InvalidOperationException("The latency histogram did not contain the requested percentile.");
    }
}
