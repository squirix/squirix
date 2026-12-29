#!/usr/bin/env dotnet
#:property TargetFramework=net11.0
#:property PublishAot=false
#:property UseAppHost=false
#:property ImplicitUsings=disable
#:include Evidence.cs

using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Tools;
using static Squirix.Tools.Evidence;

var root = Option(args, "-Results");
var revision = Option(args, "-TestedRevision");
var baselineRevision = Option(args, "-BaselineRevision");
var workload = Option(args, "-Workload");
var marker = await LoadAsync(Path.Join(root, "revision.json")).ConfigureAwait(false);
Require(
    Revision(revision) && Revision(marker.Text("workflow")) && Same(marker.Text("tested"), revision) &&
        (Same(workload, "uniform") || Same(workload, "tagged")) && Same(marker.Text("workload"), workload) &&
        Revision(baselineRevision) && Same(marker.Text("baseline"), baselineRevision) && !Same(revision, baselineRevision),
    "Incomparable routing workload");
var cases = new JsonArray();
await CompareAsync(false, [1, 48, 256]).ConfigureAwait(false);
await CompareAsync(true, [1, 48]).ConfigureAwait(false);
var output = new JsonObject { ["revision"] = JsonNode.Parse(marker.GetRawText()), ["scope"] = "steady-state-routing", ["cases"] = cases };
await File.WriteAllTextAsync(Option(args, "-OutputPath"), output.ToJsonString(), CancellationToken.None).ConfigureAwait(false);
Console.WriteLine($"Validated {cases.Count} matched {workload} Native and RESP benchmark cases.");

async Task CompareAsync(bool resp, int[] clients)
{
    var prefix = resp ? "resp-" : string.Empty;
    var baseline = await ReadAsync(prefix + "baseline", clients, resp).ConfigureAwait(false);
    var candidate = await ReadAsync(prefix + "candidate", clients, resp).ConfigureAwait(false);
    string[] fields =
    [
        "BenchmarkDotNetVersion", "OsVersion", "ProcessorName", "PhysicalCoreCount", "LogicalCoreCount",
        "RuntimeVersion", "DotNetCliVersion", "Architecture", "HasRyuJit", "Configuration",
    ];
    foreach (var field in fields)
    {
        var value = baseline.Host.GetProperty(field);
        Require(!string.IsNullOrWhiteSpace(value.ToString()) && JsonElement.DeepEquals(value, candidate.Host.GetProperty(field)), field);
    }

    var runtime = candidate.Host.Text("RuntimeVersion");
    Require(runtime.StartsWith(".NET 10.", StringComparison.Ordinal), runtime);
    foreach (var size in clients)
    {
        var left = baseline.Rows[size];
        var right = candidate.Rows[size];
        Require(Same(left.Text("DisplayInfo"), right.Text("DisplayInfo")) && !string.IsNullOrWhiteSpace(left.Text("DisplayInfo")), "Different jobs");
        var before = baseline.Counters[size];
        var after = candidate.Counters[size];
        Require(
            before["operations"] == after["operations"] && before["writes"] == after["writes"] &&
                (resp || before["latencySamples"] == after["latencySamples"]),
            "Different workloads");
        JsonNode item = new JsonObject
        {
            ["protocol"] = resp ? "RESP" : "Native",
            ["clients"] = size,
            ["runtime"] = runtime,
            ["baseline"] = Result(left, before),
            ["candidate"] = Result(right, after),
        };
        cases.Add(item);
    }
}

static JsonObject Result(JsonElement row, Dictionary<string, decimal> counters)
{
    var metrics = new JsonObject();
    foreach (var (name, value) in counters)
        metrics[name] = value;

    return new JsonObject
    {
        ["meanNs"] = row.GetProperty("Statistics").Metric("Mean"),
        ["bytesPerOperation"] = row.GetProperty("Memory").Metric("BytesAllocatedPerOperation"),
        ["counters"] = metrics,
    };
}

async Task<Run> ReadAsync(string name, int[] clients, bool resp)
{
    var reports = Directory.GetFiles(Path.Join(root, name, "results"), "*-report-full.json");
    Require(reports.Length == 1, name);
    var report = await LoadAsync(reports[0]).ConfigureAwait(false);
    var lines = await File.ReadAllLinesAsync(Path.Join(root, name + ".log"), CancellationToken.None).ConfigureAwait(false);
    var result = new Run(report.GetProperty("HostEnvironmentInfo"));
    var shape = resp ? Patterns.Resp : Patterns.Native;
    foreach (var row in report.Rows("Benchmarks"))
    {
        var match = shape.Match(row.Text("Parameters"));
        Require(
            match.Success && Same(row.Text("Type"), resp ? "RespReplicatedRoutingBenchmarks" : "ReplicatedWriteThroughputBenchmarks") &&
                Same(row.Text("Method"), resp ? "ReadAndWriteAsync" : "MixedReplicatedWorkloadAsync"),
            name);
        var size = int.Parse(match.Groups["count"].Value, CultureInfo.InvariantCulture);
        Require(Array.IndexOf(clients, size) >= 0 && result.Rows.TryAdd(size, row), $"Duplicate or unexpected size {size}");
        if (!row.TryGetProperty("Statistics", out var stats) || stats.ValueKind != JsonValueKind.Object ||
            !stats.TryGetProperty("Mean", out var mean) || mean.ValueKind != JsonValueKind.Number)
        {
            var failure = Array.FindLast(lines, static line => Patterns.Error.IsMatch(line));
            throw new InvalidDataException($"Missing statistics for {size} clients in {name}.log. {failure}");
        }

        var samples = stats.Rows("OriginalValues");
        Require(stats.Number("N") == 3 && samples.Length == 3 && stats.Metric("Mean") > 0 && row.GetProperty("Memory").Metric("BytesAllocatedPerOperation") > 0, name);
        foreach (var sample in samples)
            Require(double.IsFinite(sample.GetDouble()) && sample.GetDouble() > 0, name);
    }

    foreach (var line in lines)
    {
        Require(!line.Contains("// ERROR:", StringComparison.Ordinal), line);
        var match = Patterns.Sample.Match(line);
        if (!match.Success || !Same(match.Groups["protocol"].Value, resp ? "RESP" : "write"))
            continue;

        var size = int.Parse(match.Groups["count"].Value, CultureInfo.InvariantCulture);
        var counters = new Dictionary<string, decimal>(StringComparer.OrdinalIgnoreCase);
        Require(Array.IndexOf(clients, size) >= 0 && result.Counters.TryAdd(size, counters), name);
        foreach (Match counter in Patterns.Counter.Matches(match.Groups["values"].Value))
        {
            var value = decimal.Parse(counter.Groups["number"].Value, CultureInfo.InvariantCulture);
            counters.Add(counter.Groups["key"].Value, value);
        }

        Require(counters["p50"] <= counters["p95"] && counters["p95"] <= counters["p99"] && counters["p99"] > 0, name);
        if (resp)
        {
            Require(
                counters["reads"] > 0 && counters["reads"] == counters["writes"] &&
                    counters["operations"] == counters["reads"] + counters["writes"] && counters["operations"] % 1024 == 0,
                name);
        }
        else
        {
            Require(counters["latencySamples"] > 0 && counters["writes"] > 0 && counters["flushes"] > 0, name);
        }

        Require(
            counters["forwards"] == 0 && (!resp || counters["redirects"] == 0) &&
                counters["operations"] > 0 && counters[resp ? "requests" : "directRequests"] == counters["operations"],
            name);
    }

    Require(result.Rows.Count == clients.Length && result.Counters.Count == clients.Length, name);
    return result;
}

namespace Squirix.Tools
{
    internal sealed record Run(JsonElement Host)
    {
        internal Dictionary<int, JsonElement> Rows { get; } = [];

        internal Dictionary<int, Dictionary<string, decimal>> Counters { get; } = [];
    }

    /// <summary>BenchmarkDotNet log fields and parameter shapes.</summary>
    internal static partial class Patterns
    {
        [GeneratedRegex(@"^Clients=(?<count>\d+)$", RegexOptions.CultureInvariant, 1000)]
        internal static partial Regex Resp { get; }

        [GeneratedRegex(@"^Clients=(?<count>\d+)&Eviction=default$", RegexOptions.CultureInvariant, 1000)]
        internal static partial Regex Native { get; }

        [GeneratedRegex(@"^\s*(?:---> |// ERROR:|\S+Exception:)", RegexOptions.CultureInvariant, 1000)]
        internal static partial Regex Error { get; }

        [GeneratedRegex(@"^// Replicated (?<protocol>RESP|write) throughput \(Clients=(?<count>\d+)\): (?<values>.*)$", RegexOptions.CultureInvariant, 1000)]
        internal static partial Regex Sample { get; }

        [GeneratedRegex(@"(?:^| )(?<key>[A-Za-z][A-Za-z0-9]*)=(?<number>\d+(?:\.\d+)?)(?= |$)", RegexOptions.CultureInvariant, 1000)]
        internal static partial Regex Counter { get; }
    }
}
