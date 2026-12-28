#!/usr/bin/env dotnet
#:property TargetFramework=net11.0
#:property PublishAot=false
#:property UseAppHost=false
#:property ImplicitUsings=disable
#:include Evidence.cs
#:include ../internal/shared/ToolCommand.cs

using System;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Tools;
using static Squirix.Tools.Evidence;

if (args is not [var tool, var native, var resp])
    throw new ArgumentException("Expected tool, native endpoint and RESP endpoint.", nameof(args));

foreach (var endpoint in new[] { native, resp })
{
    await CheckAsync(tool, endpoint).ConfigureAwait(false);
    Console.WriteLine($"PASS {endpoint}");
}

static async Task CheckAsync(string tool, string endpoint)
{
    var timer = Stopwatch.StartNew();
    var reads = await TextAsync(tool, endpoint, "get", ["37", "4", "--warmup", "1"]).ConfigureAwait(false);
    Require(reads == 37 && timer.Elapsed.TotalSeconds >= 1, "Fixed count or warmup mismatch");
    timer.Restart();
    var writes = await TextAsync(tool, endpoint, "set", ["--duration", "1", "--warmup", "1", "--concurrency", "4"]).ConfigureAwait(false);
    Require(writes > 0 && timer.Elapsed.TotalSeconds >= 2, "Timed writes or warmup mismatch");
    var conflict = await InvokeAsync(tool, endpoint, ["get", "37", "--duration", "1", "--format", "json"]).ConfigureAwait(false);
    Require(conflict is (2, "", _) && conflict.Error.Contains("Usage:", StringComparison.Ordinal), "Expected usage on stderr");
    Require(await TextAsync(tool, endpoint, "set", ["7", "4", "--format", "text"]).ConfigureAwait(false) == 7, "Wrong explicit text count");

    var fixedRun = await ReportAsync(tool, endpoint, "get", ["37", "4", "--warmup", "1"]).ConfigureAwait(false);
    Require(fixedRun.Number("operations") == 37 && fixedRun.Number("requestedOperations") == 37, "Expected 37 measured reads");
    Require(fixedRun.Number("warmupSeconds") == 1 && fixedRun.GetProperty("durationSeconds").ValueKind is JsonValueKind.Null, "Wrong fixed settings");
    var timed = await ReportAsync(tool, endpoint, "set", ["--duration", "1", "--concurrency", "4"]).ConfigureAwait(false);
    Require(timed.Number("durationSeconds") == 1 && timed.Metric("elapsedSeconds") >= 1, "Expected one measured second");
    Require(timed.Number("warmupSeconds") == 0 && timed.GetProperty("requestedOperations").ValueKind is JsonValueKind.Null, "Wrong timed settings");
    var invalid = await InvokeAsync(tool, endpoint, ["get", "--format", "csv"]).ConfigureAwait(false);
    Require(invalid is (2, "", _) && invalid.Error.Contains("--format text", StringComparison.Ordinal), "Expected format error on stderr");
    await FilesAsync(tool, endpoint).ConfigureAwait(false);
}

static async Task<int> TextAsync(string tool, string endpoint, string workload, string[] options)
{
    var (code, output, error) = await InvokeAsync(tool, endpoint, [workload, .. options]).ConfigureAwait(false);
    Require(code == 0 && error.Length == 0, $"{endpoint} {workload} failed: {error}");
    var match = Layout.Report.Match(output.Trim());
    Require(match.Success && Same(match.Groups["work"].Value, workload), $"Invalid report: {output}");
    var speed = double.Parse(match.Groups["speed"].Value, CultureInfo.InvariantCulture);
    var median = double.Parse(match.Groups["median"].Value, CultureInfo.InvariantCulture);
    var tail = double.Parse(match.Groups["tail"].Value, CultureInfo.InvariantCulture);
    Require(speed > 0 && tail >= median, output);
    return int.Parse(match.Groups["count"].Value, CultureInfo.InvariantCulture);
}

static async Task<JsonElement> ReportAsync(string tool, string endpoint, string workload, string[] options)
{
    var (code, output, error) = await InvokeAsync(tool, endpoint, [workload, .. options, "--format", "json"]).ConfigureAwait(false);
    Require(code == 0 && error.Length == 0, $"Expected clean JSON: {error}");
    var report = Parse(Encoding.UTF8.GetBytes(output));
    var scheme = new Uri(endpoint).Scheme;
    Require(report.Number("schemaVersion") == 1, "Unexpected schema");
    Require(Same(report.Text("protocol"), Same(scheme, "redis") || Same(scheme, "rediss") ? "resp" : "sdk"), "Wrong protocol");
    Require(report.GetProperty("tls").GetBoolean() == (Same(scheme, "https") || Same(scheme, "rediss")), "Wrong TLS flag");
    Require(Same(report.Text("workload"), workload) && report.Number("concurrency") == 4, "Wrong workload or worker count");
    var elapsed = report.Metric("elapsedSeconds");
    var count = report.Number("operations");
    Require(elapsed > 0 && count > 0, "No measured operations");
    var expected = count / elapsed;
    var actual = report.Metric("opsPerSecond");
    Require(double.IsFinite(expected) && Math.Abs(actual - expected) <= 1e-9 * Math.Max(expected, Math.Abs(actual)), "Throughput mismatch");
    var median = report.Metric("p50Ms");
    Require(median >= 0 && median <= report.Metric("p99Ms"), "Incorrect percentiles");
    Console.WriteLine(output.Trim());
    return report;
}

static async Task FilesAsync(string tool, string endpoint)
{
    const string Original = "Existing report\n";
    var directory = Directory.CreateTempSubdirectory("squirix-bench-output-");
    try
    {
        var path = Path.Join(directory.FullName, "existing.json");
        await File.WriteAllTextAsync(path, Original, CancellationToken.None).ConfigureAwait(false);
        var existing = await InvokeAsync(tool, endpoint, ["get", "1", "1", "--format", "json", "--output", path]).ConfigureAwait(false);
        Require(existing is (1, "", _) && existing.Error.Contains("existing.json", StringComparison.Ordinal), "Expected file error on stderr");
        Require(Same(await File.ReadAllTextAsync(path, CancellationToken.None).ConfigureAwait(false), Original), "Existing report modified");
        Require(directory.GetFileSystemInfos().Length == 1, "Incomplete report left behind");
        File.Delete(path);

        var json = Path.Join(directory.FullName, "benchmark report.json");
        var result = await InvokeAsync(tool, endpoint, ["get", "37", "4", "--format", "json", "--output", json]).ConfigureAwait(false);
        Require(result is (0, "", ""), $"JSON file output failed: {result.Error}");
        var report = await LoadAsync(json).ConfigureAwait(false);
        Require(report.Number("schemaVersion") == 1 && report.Number("operations") == 37, "Incorrect JSON file");
        var text = Path.Join(directory.FullName, "report.txt");
        result = await InvokeAsync(tool, endpoint, ["set", "7", "4", "--output", text]).ConfigureAwait(false);
        Require(result is (0, "", ""), $"Text file output failed: {result.Error}");
        var content = await File.ReadAllTextAsync(text, CancellationToken.None).ConfigureAwait(false);
        Require(content.StartsWith("set: 7 operations, ", StringComparison.Ordinal), "Incorrect text file");
        Require(File.Exists(json) && directory.GetFileSystemInfos().Length == 2, "Unexpected report files");
    }
    finally
    {
        directory.Delete(true);
    }
}

static async Task<(int Code, string Output, string Error)> InvokeAsync(string tool, string endpoint, string[] options)
{
    var start = ToolCommand.StartInfo([tool, endpoint, "benchmark-smoke", .. options], Environment.CurrentDirectory);
    using var process = new Process { StartInfo = start };
    Require(process.Start(), tool);
    var output = process.StandardOutput.ReadToEndAsync(CancellationToken.None);
    var error = process.StandardError.ReadToEndAsync(CancellationToken.None);
    try
    {
        await ToolCommand.WaitAsync(process, TimeSpan.FromSeconds(20), CancellationToken.None).ConfigureAwait(false);
    }
    finally
    {
        _ = await Task.WhenAll(output, error).ConfigureAwait(false);
    }

    return (process.ExitCode, await output.ConfigureAwait(false), await error.ConfigureAwait(false));
}

namespace Squirix.Tools
{
    /// <summary>Parses benchmark text output.</summary>
    internal static partial class Layout
    {
        [GeneratedRegex(@"^(?<work>get|set): (?<count>\d+) operations, (?<speed>\d+\.\d+) ops/s, p50 (?<median>\d+\.\d+) ms, p99 (?<tail>\d+\.\d+) ms$", RegexOptions.ExplicitCapture, 1000)]
        internal static partial Regex Report { get; }
    }
}
