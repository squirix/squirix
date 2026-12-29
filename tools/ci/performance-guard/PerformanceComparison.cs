using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Runtime.InteropServices;
using System.Text;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;

namespace Squirix.Tools;

/// <summary>Validates native benchmark measurements made on the same runner against a pinned release.</summary>
internal static partial class PerformanceComparison
{
    private static readonly string[] HostFields =
    [
        "ProcessorName", "LogicalCoreCount", "Architecture", "OsVersion",
        "RuntimeVersion", "DotNetCliVersion", "BenchmarkDotNetVersion",
    ];

    [GeneratedRegex("\\A[0-9a-f]{40}\\z", RegexOptions.CultureInvariant, 1000)]
    private static partial Regex CommitSha { get; }

    [GeneratedRegex(@"^using Squirix\.Server\.ClusterRuntime(?=[.;])", RegexOptions.Multiline | RegexOptions.CultureInvariant, 1000)]
    private static partial Regex ClusterImport { get; }

    [GeneratedRegex("\\A[a-z][a-z0-9-]*\\z", RegexOptions.CultureInvariant, 1000)]
    private static partial Regex SuiteName { get; }

    /// <summary>Adapts only benchmark imports when building against a server predating the cluster namespace rename.</summary>
    /// <param name="source">Current benchmark source.</param>
    /// <param name="legacyCluster">Whether the pinned server still uses the original namespace.</param>
    /// <returns>The source with the imports expected by the pinned server.</returns>
    internal static string BaselineSource(string source, bool legacyCluster) =>
        legacyCluster ? ClusterImport.Replace(source, "using Squirix.Server.Cluster") : source;

    /// <summary>Reads the manifest and validates the fields needed to select and compare measurements.</summary>
    /// <param name="path">The manifest file.</param>
    /// <returns>The validated manifest.</returns>
    internal static async Task<JsonObject> LoadManifestAsync(string path)
    {
        var manifest = JsonNode.Parse(await File.ReadAllTextAsync(path, CancellationToken.None).ConfigureAwait(false))!.AsObject();
        var sha = manifest["baselineCommit"]!.GetValue<string>();
        Require(CommitSha.IsMatch(sha), "The baseline must be an immutable full commit SHA.");

        foreach (var name in new[] { "timeTolerance", "allocationTolerance", "maxRelativeStandardError" })
            Require(FiniteNumber(manifest[name], name) < 1, $"Invalid {name}.");

        Require(
            manifest["minSamples"] is JsonValue samples && samples.TryGetValue<int>(out var minimum) && minimum >= 5,
            "At least five measured iterations are required.");

        var cases = new HashSet<string>(StringComparer.Ordinal);
        var suites = new HashSet<string>(StringComparer.Ordinal);
        foreach (var suite in manifest["suites"]!.AsArray())
        {
            var name = suite?["name"]?.GetValue<string>() ?? string.Empty;
            Require(SuiteName.IsMatch(name) && suites.Add(name), "Suite names must be unique lowercase path components using letters, digits and hyphens.");
            Require(
                suite!["filters"]!.AsArray().Count > 0 && suite["sources"]!.AsArray().Count > 0,
                "Each suite needs filters and shared benchmark sources.");

            foreach (var item in suite["cases"]!.AsArray())
            {
                var caseName = item?["name"]?.GetValue<string>();
                Require(
                    !string.IsNullOrEmpty(caseName) && cases.Add(caseName)
                    && item?["checkTime"] is JsonValue checkTime && checkTime.TryGetValue<bool>(out _),
                    "Benchmark cases must have unique names and an explicit timing policy.");
                if (item!.AsObject().ContainsKey("warnOnTime"))
                {
                    Require(
                        item["warnOnTime"] is JsonValue flag && flag.TryGetValue<bool>(out var warn)
                        && (!warn || item["checkTime"]!.GetValue<bool>()),
                        "warnOnTime must be a boolean and requires timing to be enabled when true.");
                }
            }
        }

        Require(cases.Count > 0, "The guard must select benchmark cases.");
        return manifest;
    }

    /// <summary>Restricts the manifest to one suite and returns its original index to preserve pair ordering.</summary>
    /// <param name="manifest">The validated performance manifest to restrict.</param>
    /// <param name="name">Name of the suite to keep.</param>
    /// <returns>The index of the suite before restriction.</returns>
    /// <exception cref="InvalidDataException">The manifest has no suite with the requested name.</exception>
    internal static int SelectSuite(JsonObject manifest, string name)
    {
        var suites = manifest["suites"]!.AsArray();
        for (var index = 0; index < suites.Count; index++)
        {
            var suite = suites[index]!;
            if (string.Equals(suite["name"]!.GetValue<string>(), name, StringComparison.Ordinal))
            {
                manifest["suites"] = new JsonArray(suite.DeepClone());
                return index;
            }
        }

        throw new InvalidDataException($"Unknown performance guard suite '{name}'");
    }

    /// <summary>Compares native measurements and returns the Markdown report and failures by benchmark.</summary>
    /// <param name="manifest">The validated comparison policy and expected cases.</param>
    /// <param name="baselineDirectory">The baseline suite results.</param>
    /// <param name="currentDirectory">The current suite results.</param>
    /// <returns>The report, blocking failures, host identity and advisory timing findings.</returns>
    internal static async Task<(string Markdown, SortedDictionary<string, List<string>> Failures, JsonArray Host, List<string> Warnings)> CompareAsync(
        JsonObject manifest, string baselineDirectory, string currentDirectory)
    {
        var advisory = new HashSet<string>(StringComparer.Ordinal);
        var cases = ExpectedCases(manifest, advisory);
        var warnings = new List<string>();
        var minSamples = manifest["minSamples"]!.GetValue<int>();
        var (baselineHost, baseline) = await ReadResultsAsync(baselineDirectory, cases, minSamples).ConfigureAwait(false);
        var (currentHost, current) = await ReadResultsAsync(currentDirectory, cases, minSamples).ConfigureAwait(false);
        Require(
            JsonNode.DeepEquals(baselineHost, currentHost),
            "Baseline and current reports must use the same host, SDK, runtime and BenchmarkDotNet version.");

        var timeTolerance = manifest["timeTolerance"]!.GetValue<double>();
        var allocationTolerance = manifest["allocationTolerance"]!.GetValue<double>();
        var noise = manifest["maxRelativeStandardError"]!.GetValue<double>();
        var failures = new SortedDictionary<string, List<string>>(StringComparer.Ordinal);
        var lines = new List<string>
        {
            "### Pinned-source performance guard",
            string.Empty,
            $"Baseline commit: {manifest["baselineCommit"]}.",
            string.Create(CultureInfo.InvariantCulture, $"Time budget: +{timeTolerance:0%}; allocation budget: +{allocationTolerance:0%}."),
            "Times are medians from native child processes on this runner. Timing warnings do not affect allocation checks.",
            string.Empty,
            "| Benchmark | Release ns/op | Current ns/op | Time change | Release B/op | Current B/op | Result |",
            "|---|---:|---:|---:|---:|---:|---|",
        };
        foreach (var (name, checkTime) in cases)
        {
            var old = baseline[name];
            var sample = current[name];
            var reasons = new List<string>();
            double? change = checkTime && old.Median != 0 ? (sample.Median / old.Median) - 1 : null;
            if (sample.Allocated > old.Allocated * (1 + allocationTolerance))
                reasons.Add("allocation regression");

            var warn = advisory.Contains(name);
            List<string> timing = warn ? [] : reasons;
            if (checkTime)
            {
                if (old.Mean == 0 || (old.Error / old.Mean) > noise)
                    timing.Add("noisy release measurement; rerun");
                if (sample.Mean == 0 || (sample.Error / sample.Mean) > noise)
                    timing.Add("noisy current measurement; rerun");
                if (old.Median == 0 || change > timeTolerance + 1e-12)
                    timing.Add("time regression");
            }

            if (reasons.Count > 0)
                failures.Add(name, reasons);

            var delta = change == null ? "allocation only" : change.Value.ToString("+0.0%;-0.0%;+0.0%", CultureInfo.InvariantCulture);
            var verdict = reasons.Count == 0 ? "ok" : string.Join(", ", reasons);
            if (warn && timing.Count > 0)
            {
                var warning = string.Create(
                    CultureInfo.InvariantCulture,
                    $"Timing warning — {string.Join(", ", timing)} (change {delta}, baseline RSE {old.Error / old.Mean:P2}, current RSE {sample.Error / sample.Mean:P2})");
                warnings.Add($"{name}: {warning}");
                verdict = reasons.Count == 0 ? warning : $"{verdict}; {warning}";
            }

            lines.Add(string.Create(
                CultureInfo.InvariantCulture,
                $"| {name} | {old.Median:F3} | {sample.Median:F3} | {delta} | {old.Allocated:g6} | {sample.Allocated:g6} | {verdict} |"));
        }

        return (string.Join('\n', lines) + "\n", failures, baselineHost, warnings);
    }

    internal static async Task WriteWarningsAsync(List<string> warnings, CancellationToken cancellationToken)
    {
        foreach (var warning in warnings)
        {
            var message = new StringBuilder(warning).Replace("%", "%25").Replace("\r", "%0D").Replace("\n", "%0A");
            await Console.Out.WriteLineAsync($"::warning::{message}".AsMemory(), cancellationToken).ConfigureAwait(false);
        }
    }

    private static SortedDictionary<string, bool> ExpectedCases(JsonObject manifest, HashSet<string> advisory)
    {
        var cases = new SortedDictionary<string, bool>(StringComparer.Ordinal);
        foreach (var suite in manifest["suites"]!.AsArray())
            foreach (var item in suite!["cases"]!.AsArray())
            {
                var name = item!["name"]!.GetValue<string>();
                cases.Add(name, item["checkTime"]!.GetValue<bool>());
                if (item["warnOnTime"]?.GetValue<bool>() == true)
                    _ = advisory.Add(name);
            }

        return cases;
    }

    private static async Task<(JsonArray Host, Dictionary<string, Measurement> Results)> ReadResultsAsync(
        string directory, SortedDictionary<string, bool> expected, int minSamples)
    {
        var files = new SortedSet<string>(StringComparer.Ordinal);
        if (Directory.Exists(directory))
        {
            foreach (var suite in Directory.EnumerateDirectories(directory))
            {
                var resultsDirectory = Path.Join(suite, "results");
                if (Directory.Exists(resultsDirectory))
                    files.UnionWith(Directory.EnumerateFiles(resultsDirectory, "*.json"));
            }
        }

        var results = new Dictionary<string, Measurement>(StringComparer.Ordinal);
        JsonArray? host = null;
        foreach (var file in files)
        {
            var report = JsonNode.Parse(await File.ReadAllTextAsync(file, CancellationToken.None).ConfigureAwait(false))!;
            var identity = ReadHost(report, file);
            if (host != null && !JsonNode.DeepEquals(host, identity))
                throw new InvalidDataException("Reports came from different hosts or runtimes.");

            host = identity;
            foreach (var benchmark in report["Benchmarks"]?.AsArray() ?? [])
            {
                var parameters = benchmark?["Parameters"]?.GetValue<string>();
                var suffix = string.IsNullOrEmpty(parameters) ? string.Empty : $"({parameters})";
                var name = $"{benchmark!["Type"]}.{benchmark["Method"]}{suffix}";
                if (results.ContainsKey(name))
                    throw new InvalidDataException($"Duplicate result for {name}.");

                results.Add(name, ReadMeasurement(benchmark, name, minSamples, expected.GetValueOrDefault(name, true)));
            }
        }

        var missing = new SortedSet<string>(expected.Keys, StringComparer.Ordinal);
        missing.ExceptWith(results.Keys);
        var unexpected = new SortedSet<string>(results.Keys, StringComparer.Ordinal);
        unexpected.ExceptWith(expected.Keys);
        Require(
            missing.Count == 0 && unexpected.Count == 0 && host != null,
            $"Benchmark set mismatch: missing=[{string.Join(", ", missing)}]; unexpected=[{string.Join(", ", unexpected)}].");
        return (host!, results);
    }

    private static JsonArray ReadHost(JsonNode report, string path)
    {
        var host = new JsonArray();
        foreach (var field in HostFields)
        {
            var value = report["HostEnvironmentInfo"]?[field];
            if (value == null || value.ToString().Length == 0)
                throw new InvalidDataException($"Missing host identity in {path}.");

            host.Add(value.DeepClone());
        }

        return host;
    }

    private static Measurement ReadMeasurement(JsonNode benchmark, string name, int minSamples, bool checkTime)
    {
        if (benchmark["DisplayInfo"]?.GetValue<string>().Contains("InProcess", StringComparison.Ordinal) == true)
            throw new InvalidDataException("Timing comparisons require native child processes, not in-process reports.");

        var statistics = benchmark["Statistics"];
        var samples = statistics?["OriginalValues"]?.AsArray() ?? [];
        if (samples.Count < minSamples || statistics?["N"]?.GetValue<int>() != samples.Count)
            throw new InvalidDataException($"{name} has insufficient measurement samples; Dry/Smoke output is not valid.");

        var values = new double[samples.Count];
        for (var i = 0; i < values.Length; i++)
            values[i] = FiniteNumber(samples[i], name);

        Array.Sort(values);
        var middle = values.Length / 2;
        var median = (values.Length % 2) != 0 ? values[middle] : (values[middle - 1] + values[middle]) / 2;
        var mean = FiniteNumber(statistics["Mean"], $"{name} mean");
        var error = FiniteNumber(statistics["StandardError"], $"{name} standard error");
        var allocated = FiniteNumber(benchmark["Memory"]?["BytesAllocatedPerOperation"], $"{name} allocated bytes");
        Require(mean != 0 || !checkTime, $"{name} has no measurable execution time.");
        return new Measurement(median, mean, error, allocated);
    }

    private static double FiniteNumber(JsonNode? value, string label)
    {
        var number = value is JsonValue item && item.TryGetValue<double>(out var parsed) ? parsed : double.NaN;
        Require(double.IsFinite(number) && number >= 0, $"{label} must be a finite number >= 0.");
        return number;
    }

    private static void Require(bool condition, string message)
    {
        if (!condition)
            throw new InvalidDataException(message);
    }

    [StructLayout(LayoutKind.Auto)]
    private readonly record struct Measurement(double Median, double Mean, double Error, double Allocated);
}
