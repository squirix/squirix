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
using System.Threading;
using static Squirix.Tools.Evidence;

var root = Option(args, "-Results");
var workflow = Option(args, "-Revision");
var workload = Option(args, "-Workload");
var run = await LoadAsync(Path.Join(root, "rebalance.json")).ConfigureAwait(false);
var batches = await LoadAsync(Path.Join(root, "rebalance.batches.json")).ConfigureAwait(false);
var source = run.Text("sourceGroup");
var target = run.Text("targetGroup");
var join = run.Metric("joinToCutoverMs");
string[] workloads = ["uniform", "tagged", "skewed", "large", "hot"];
Require(
    Revision(workflow) && Same(run.Text("revision"), workflow) && Array.IndexOf(workloads, workload) >= 0 &&
        Same(run.Text("workload"), workload) && join > 0 && run.Number("replicas") == 3 && Identity(source) && Identity(target) &&
        !Same(source, target) && Same(source, batches.Text("sourceGroup")) && Same(target, batches.Text("targetGroup")),
    "Invalid rebalance identity");
var attempts = new HashSet<string>(StringComparer.Ordinal);
var count = 0;
var earliest = long.MaxValue;
long latest = 0;
long bytes = 0;
double longest = 0;
var populated = false;
foreach (var batch in batches.Rows("attempts"))
{
    var from = batch.Text("sourceGroup");
    var to = batch.Text("targetGroup");
    Require(Identity(batch.Text("attempt")) && attempts.Add(batch.Text("attempt")) && Identity(from) && Identity(to) && !Same(from, to), "Invalid handoff");
    if (!Same(from, source) || !Same(to, target) || batch.GetProperty("stallMs").ValueKind == JsonValueKind.Null ||
        batch.Metric("stallMs") <= 0 || batch.Number("frozenAt") <= 0 || batch.Number("activatedAt") <= batch.Number("frozenAt"))
        continue;

    count++;
    earliest = Math.Min(earliest, batch.GetProperty("boundaries").Number("begun"));
    latest = Math.Max(latest, batch.Number("activatedAt"));
    bytes = checked(bytes + batch.Number("bytes"));
    longest = Math.Max(longest, batch.Metric("stallMs"));
    populated |= batch.Number("bytes") > 0 && batch.Number("keys") > 0;
}

Require(populated && earliest > 0 && latest > earliest && batches.Number("ticksPerSecond") > 0, "Missing populated transfer or timestamps");
var elapsed = (latest - earliest) * 1000.0 / batches.Number("ticksPerSecond");
var lines = new List<string>
{
    $"### Rebalance {workload} ({workflow})",
    string.Empty,
    $"Join to cutover {Format(join)} ms. First batch to last activation {Format(elapsed)} ms.",
    $"Completed batches {count}. Longest fence {Format(longest)} ms. Image bytes {bytes}.",
    string.Empty,
    "| Phase | Successful ops/s | Transport failures | Unknown commits | Read count | Read p50/p95/p99 ms | Write count | Write p50/p95/p99 ms |",
    "| --- | ---: | ---: | ---: | ---: | --- | ---: | --- |",
};
foreach (var phase in new[] { "beforeJoin", "duringJoin", "duringFence", "afterCutover" })
{
    var sample = run.GetProperty(phase);
    var rate = sample.Metric("successfulPerSecond");
    var failures = sample.Number("transportFailures");
    var unknown = sample.Number("unknownCommits");
    Require(sample.Metric("seconds") > 0 && rate >= 0 && failures >= 0 && unknown >= 0, phase);
    var reads = Describe(sample.GetProperty("reads"), phase);
    var writes = Describe(sample.GetProperty("writes"), phase);
    lines.Add($"| {phase} | {Format(rate)} | {failures} | {unknown} | {reads} | {writes} |");
}

lines.Add(string.Empty);
lines.Add("Calls are grouped by start time. Fence windows overlap the join interval. Missing percentiles have too few successful calls.");
lines.Add(string.Empty);
foreach (var phase in new[] { "beforeJoin", "joined", "afterCutover" })
{
    var nodes = run.GetProperty("serverMemory").Rows(phase);
    Require(nodes.Length == (Same(phase, "beforeJoin") ? 3 : 4), phase);
    long total = 0;
    foreach (var node in nodes)
    {
        Require(node.Number("workingSetBytes") > 0 && node.Number("peakWorkingSetBytes") > 0, phase);
        total = checked(total + node.Number("workingSetBytes"));
    }

    lines.Add($"- {phase} working set across {nodes.Length} servers {Format(total / 1048576d)} MiB");
}

foreach (var phase in new[] { "before", "after" })
{
    var files = 0;
    foreach (var path in Directory.EnumerateFiles(root, $"rebalance.{phase}.node-*.prom"))
    {
        if (new FileInfo(path).Length > 0)
            files++;
    }

    Require(files == (Same(phase, "before") ? 3 : 4), $"Missing metrics {phase}");
}

var summary = JsonNode.Parse(run.GetRawText())!;
summary["handoff"] = new JsonObject
{
    ["completedBatches"] = count,
    ["logicalImageBytes"] = bytes,
    ["firstBatchToActivationMs"] = elapsed,
    ["maxFenceMs"] = longest,
};
await File.WriteAllTextAsync(Path.Join(root, "rebalance-summary.json"), summary.ToJsonString(), CancellationToken.None).ConfigureAwait(false);
await File.WriteAllLinesAsync(Path.Join(root, "rebalance-summary.md"), lines, CancellationToken.None).ConfigureAwait(false);
if (Environment.GetEnvironmentVariable("GITHUB_STEP_SUMMARY") is { Length: > 0 } destination)
    await File.AppendAllLinesAsync(destination, lines, CancellationToken.None).ConfigureAwait(false);

static string Format(double value)
{
    return value.ToString("0.###", CultureInfo.InvariantCulture);
}

static string Describe(JsonElement sample, string phase)
{
    var count = sample.Number("count");
    Require(count >= 0 && (count > 0 || Same(phase, "duringFence")), phase);
    var values = new List<string>(3);
    double previous = 0;
    foreach (var (field, limit) in new[] { ("p50Ms", 1), ("p95Ms", 20), ("p99Ms", 100) })
    {
        var reported = sample.GetProperty(field).ValueKind != JsonValueKind.Null;
        Require(reported == (count >= limit), field);
        if (reported)
        {
            var value = sample.Metric(field);
            Require(value >= previous, field);
            previous = value;
            values.Add(Format(value));
        }
        else
        {
            values.Add("n/a");
        }
    }

    return $"{count} | {string.Join(" / ", values)}";
}
