using System;
using System.Globalization;

namespace Squirix.Benchmark;

internal sealed class Options
{
    private Options(Uri endpoint, string cache, string workload)
    {
        Endpoint = endpoint;
        Cache = cache;
        Workload = workload;
    }

    internal Uri Endpoint { get; }

    internal string Cache { get; }

    internal string Workload { get; }

    internal bool Read => string.Equals(Workload, "get", StringComparison.Ordinal);

    internal bool Resp => string.Equals(Endpoint.Scheme, "redis", StringComparison.Ordinal) || string.Equals(Endpoint.Scheme, "rediss", StringComparison.Ordinal);

    internal int Operations { get; private set; } = 10_000;

    internal int Concurrency { get; private set; } = 16;

    internal TimeSpan Warmup { get; private set; }

    internal TimeSpan Duration { get; private set; }

    internal bool Json { get; private set; }

    internal string? OutputPath { get; private set; }

    internal int WorkerCount => Duration > TimeSpan.Zero ? Concurrency : Math.Min(Concurrency, Operations);

    internal TimeSpan KeyLifetime => TimeSpan.FromHours(1) + Warmup + Duration;

    internal static Options? Parse(string[] args)
    {
        if (args.Length < 3 || !Uri.TryCreate(args[0], UriKind.Absolute, out var endpoint) ||
            endpoint.Scheme is not ("tcp" or "https" or "redis" or "rediss") || endpoint.Port <= 0 ||
            string.IsNullOrEmpty(endpoint.Host) || endpoint.UserInfo.Length != 0 ||
            string.IsNullOrWhiteSpace(args[1]) || args[2] is not ("get" or "set"))
            return null;

        var options = new Options(endpoint, args[1], args[2]);
        var index = 3;
        var fixedCount = index < args.Length && !args[index].StartsWith("--", StringComparison.Ordinal);
        if (fixedCount)
        {
            if (!TryReadNumber(args[index++], 1, 1_000_000, out var operations))
                return null;

            options.Operations = operations;
            if (index < args.Length && !args[index].StartsWith("--", StringComparison.Ordinal))
            {
                if (!TryReadNumber(args[index++], 1, 256, out var concurrency))
                    return null;

                options.Concurrency = concurrency;
            }
        }

        var warmupSeen = false;
        var formatSeen = false;
        var concurrencySeen = index == 5;
        for (; index < args.Length; index += 2)
        {
            if (index + 1 == args.Length)
                return null;

            var value = args[index + 1];
            switch (args[index])
            {
                case "--format" when !formatSeen && (string.Equals(value, "text", StringComparison.Ordinal) || string.Equals(value, "json", StringComparison.Ordinal)):
                    options.Json = string.Equals(value, "json", StringComparison.Ordinal);
                    formatSeen = true;
                    break;
                case "--output" when options.OutputPath == null && !string.IsNullOrWhiteSpace(value) && !value.StartsWith("--", StringComparison.Ordinal):
                    options.OutputPath = value;
                    break;
                case "--warmup" when !warmupSeen && TryReadNumber(value, 0, 3600, out var warmup):
                    options.Warmup = TimeSpan.FromSeconds(warmup);
                    warmupSeen = true;
                    break;
                case "--duration" when !fixedCount && options.Duration == TimeSpan.Zero && TryReadNumber(value, 1, 3600, out var duration):
                    options.Duration = TimeSpan.FromSeconds(duration);
                    break;
                case "--concurrency" when !concurrencySeen && TryReadNumber(value, 1, 256, out var concurrency):
                    options.Concurrency = concurrency;
                    concurrencySeen = true;
                    break;
                default:
                    return null;
            }
        }

        return options;
    }

    private static bool TryReadNumber(string text, int minimum, int maximum, out int value) =>
        int.TryParse(text, NumberStyles.None, CultureInfo.InvariantCulture, out value) && value >= minimum && value <= maximum;
}
