using System;
using System.Diagnostics;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;

namespace Squirix.Benchmark;

internal static class Run
{
    internal static async Task<(double Throughput, double P50, double P99)> MeasureAsync(
        ICache<string> cache,
        bool read,
        int operations,
        int concurrency,
        CancellationToken cancellationToken)
    {
        var keys = new string[concurrency];
        var prefix = $"squirix-bench-{Guid.NewGuid():N}";
        var payload = new string('x', 256);
        var expiration = new CacheEntryOptions { Expiration = TimeSpan.FromHours(1) };
        for (var worker = 0; worker < keys.Length; worker++)
        {
            keys[worker] = string.Create(CultureInfo.InvariantCulture, $"{prefix}-{worker}");
            await cache.SetAsync(keys[worker], payload, expiration, cancellationToken).ConfigureAwait(false);
        }

        var samples = new double[operations];
        var workers = new Task[concurrency];
        var started = Stopwatch.GetTimestamp();
        for (var worker = 0; worker < workers.Length; worker++)
            workers[worker] = MeasureWorkerAsync(worker);

        await Task.WhenAll(workers).ConfigureAwait(false);
        var elapsed = Stopwatch.GetElapsedTime(started);
        Array.Sort(samples);
        return (operations / elapsed.TotalSeconds, Percentile(samples, 50), Percentile(samples, 99));

        async Task MeasureWorkerAsync(int worker)
        {
            var key = keys[worker];
            for (var sample = worker; sample < samples.Length; sample += concurrency)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var operationStarted = Stopwatch.GetTimestamp();
                if (read)
                {
                    var value = await cache.GetValueAsync(key, cancellationToken).ConfigureAwait(false);
                    if (!value.Found || !string.Equals(value.Value, payload, StringComparison.Ordinal))
                        throw new InvalidOperationException("GET did not return the seeded benchmark value.");
                }
                else
                {
                    await cache.SetAsync(key, payload, expiration, cancellationToken).ConfigureAwait(false);
                }

                samples[sample] = Stopwatch.GetElapsedTime(operationStarted).TotalMilliseconds;
            }
        }
    }

    private static double Percentile(double[] sortedSamples, int percentile) => sortedSamples[(((sortedSamples.Length * percentile) + 99) / 100) - 1];
}
