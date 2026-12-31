#!/usr/bin/env dotnet
#:property TargetFramework=net10.0
#:property PublishAot=false
#:property UseAppHost=false
#:property ImplicitUsings=disable
#:include performance-guard/PerformanceComparison.cs
#:include performance-guard/PerformanceConfirmation.cs
#:include performance-guard/PerformanceProcess.cs

using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Tools;

if (args.Length == 1 && string.Equals(args[0], "--control-child", StringComparison.Ordinal))
{
    await Console.Out.WriteLineAsync("child started".AsMemory(), CancellationToken.None).ConfigureAwait(false);
    await Task.Delay(Timeout.InfiniteTimeSpan, TimeProvider.System, CancellationToken.None).ConfigureAwait(false);
    return 0;
}

var scratch = Directory.CreateTempSubdirectory("squirix-performance-controls-");
try
{
    const string name = "Bench.Hit";
    const string noTiming = "Bench.Zero";
    var policy = JsonNode.Parse("""
        {"timeTolerance":0.2,"allocationTolerance":0.05,"maxRelativeStandardError":0.05,"minSamples":5,"suites":[{"name":"server","project":"src/Benchmark.csproj","filters":["*Bench.*"],"cases":[{"name":"Bench.Hit","checkTime":true},{"name":"Bench.Zero","checkTime":false}]}]}
        """)!.AsObject();
    var path = Path.Join(scratch.FullName, "manifest.json");
    await WriteAsync(path, policy).ConfigureAwait(false);
    var manifest = await PerformanceComparison.LoadManifestAsync(path).ConfigureAwait(false);
    const string tested = "abcdef0123456789abcdef0123456789abcdef01";
    const string referenceCommit = "0123456789abcdef0123456789abcdef01234567";
    await MustRejectAsync(
        manifest,
        static value =>
        {
            PerformanceComparison.PinBaseline(value, tested, tested);
            return Task.FromResult(value);
        },
        "must differ").ConfigureAwait(false);
    PerformanceComparison.PinBaseline(manifest, referenceCommit, tested);
    Check(string.Equals(manifest["baselineCommit"]!.GetValue<string>(), referenceCommit, StringComparison.Ordinal), "The report must identify the exact baseline.");
    var sharded = manifest.DeepClone().AsObject();
    var second = sharded["suites"]![0]!.DeepClone();
    second["name"] = "client";
    second["cases"]![0]!["name"] = "Client.Hit";
    second["cases"]![1]!["name"] = "Client.Zero";
    sharded["suites"]!.AsArray().Add(second);
    var expectedShard = sharded.DeepClone().AsObject();
    expectedShard["suites"]!.AsArray().RemoveAt(0);
    Check(PerformanceComparison.SelectSuite(sharded, "client") == 1, "Selecting a shard must retain the original suite index.");
    Check(JsonNode.DeepEquals(sharded, expectedShard), "Selecting a shard must preserve the baseline, policy, and selected suite.");
    await MustRejectAsync(sharded, static input => Task.FromResult(PerformanceComparison.SelectSuite(input, "missing")), "Unknown performance guard suite").ConfigureAwait(false);

    var baseline = Path.Join(scratch.FullName, "baseline");
    var current = Path.Join(scratch.FullName, "current");
    var reference = Report(100, 100);
    await SaveReportAsync(baseline, reference).ConfigureAwait(false);
    var exactBudget = Report(120, 105);
    await SaveReportAsync(current, exactBudget).ConfigureAwait(false);
    var comparison = await PerformanceComparison.CompareAsync(manifest, baseline, current).ConfigureAwait(false);
    Check(comparison.Failures.Count == 0, "Exact time and allocation limits must pass.");

    var regression = Report(120.001, 105.001);
    regression["Benchmarks"]![1]!["Memory"]!["BytesAllocatedPerOperation"] = 1;
    await SaveReportAsync(current, regression).ConfigureAwait(false);
    comparison = await PerformanceComparison.CompareAsync(manifest, baseline, current).ConfigureAwait(false);
    Check(
        comparison.Failures[name].Count == 2 && comparison.Failures[noTiming].Contains("allocation regression"),
        "Both budgets must detect regressions, including zero allocations on an allocation-only benchmark.");

    var noisy = Report(100, 100, 6);
    await SaveReportAsync(current, noisy).ConfigureAwait(false);
    comparison = await PerformanceComparison.CompareAsync(manifest, baseline, current).ConfigureAwait(false);
    Check(comparison.Failures[name].Contains("noisy current measurement; rerun"), "Noisy measurements must fail.");

    (string Message, Action<JsonObject> Change)[] invalid =
    [
        ("Benchmark set mismatch", static x => x["Benchmarks"]!.AsArray().RemoveAt(0)),
        ("Benchmark set mismatch", static x => x["Benchmarks"]![0]!["Method"] = "Unexpected"),
        ("Benchmark set mismatch", static x => x["Benchmarks"]![0]!["Parameters"] = "Length=42"),
        ("Duplicate result", static x => x["Benchmarks"]!.AsArray().Add(x["Benchmarks"]![0]!.DeepClone())),
        ("native child processes", static x => x["Benchmarks"]![0]!["DisplayInfo"] = "Job(InProcess)"),
        ("insufficient measurement", static x => x["Benchmarks"]![0]!["Statistics"]!["N"] = 4),
        ("finite number", static x => x["Benchmarks"]![0]!["Statistics"]!["OriginalValues"]![0] = "NaN"),
        ("finite number", static x => x["Benchmarks"]![0]!["Statistics"]!["Mean"] = true),
        ("finite number", static x => x["Benchmarks"]![0]!["Memory"]!["BytesAllocatedPerOperation"] = -1),
        ("no measurable execution time", static x => x["Benchmarks"]![0]!["Statistics"]!["Mean"] = 0),
        ("same host", static x => x["HostEnvironmentInfo"]!["RuntimeVersion"] = "different"),
    ];
    foreach (var (message, change) in invalid)
    {
        var next = Report(100, 100);
        change(next);
        await SaveReportAsync(current, next).ConfigureAwait(false);
        await MustRejectAsync(
            (manifest, baseline, current),
            static state => PerformanceComparison.CompareAsync(state.manifest, state.baseline, state.current),
            message).ConfigureAwait(false);
    }

    policy["baselineCommit"] = null;
    await WriteAsync(path, policy).ConfigureAwait(false);
    _ = await PerformanceComparison.LoadManifestAsync(path).ConfigureAwait(false);
    foreach (var invalidCommit in new JsonNode[] { new JsonObject(), new JsonArray(), true, 42, "develop" })
    {
        policy["baselineCommit"] = invalidCommit;
        await WriteAsync(path, policy).ConfigureAwait(false);
        await MustRejectAsync(path, PerformanceComparison.LoadManifestAsync, "immutable full commit SHA").ConfigureAwait(false);
    }

    policy["baselineCommit"] = manifest["baselineCommit"]!.DeepClone();
    policy["suites"]![0]!["name"] = "../escape";
    await WriteAsync(path, policy).ConfigureAwait(false);
    await MustRejectAsync(path, PerformanceComparison.LoadManifestAsync, "unique lowercase path components").ConfigureAwait(false);

    await SaveReportAsync(current, Report(130, 100)).ConfigureAwait(false);
    var attempts = new List<int>();
    var (isolated, oneSpike, _) = await PerformanceConfirmation.ConfirmAsync(
        manifest, scratch.FullName, (_, suite, attempt, directory) => RepeatAsync(suite, attempt, directory, false)).ConfigureAwait(false);
    Check(
        oneSpike.Count == 0 && isolated.Contains("time regression: 1/3", StringComparison.Ordinal),
        "An isolated spike must clear after two good repeats.");
    Check(attempts.Count == 2 && attempts[0] == 2 && attempts[1] == 3, "Exactly two independent pairs must be requested.");

    var (_, persistent, _) = await PerformanceConfirmation.ConfirmAsync(
        manifest, scratch.FullName, (_, suite, attempt, directory) => RepeatAsync(suite, attempt, directory, true)).ConfigureAwait(false);
    Check(persistent[name].Contains("time regression"), "Two breaches of the same budget must fail.");

    var ioPolicy = manifest.DeepClone().AsObject();
    var ioCase = ioPolicy["suites"]![0]!["cases"]![0]!;
    ioCase["warnOnTime"] = true;
    await WriteAsync(path, ioPolicy).ConfigureAwait(false);
    var io = await PerformanceComparison.LoadManifestAsync(path).ConfigureAwait(false);
    ioCase["checkTime"] = false;
    await WriteAsync(path, ioPolicy).ConfigureAwait(false);
    await MustRejectAsync(path, PerformanceComparison.LoadManifestAsync, "warnOnTime").ConfigureAwait(false);

    await SaveReportAsync(baseline, Report(100, 100, 8)).ConfigureAwait(false);
    await SaveReportAsync(current, Report(130, 105, 10)).ConfigureAwait(false);
    var (summary, failures, warnings) = await PerformanceConfirmation.ConfirmAsync(
        io, scratch.FullName, static (_, _, _, _) => throw new InvalidOperationException("Timing warnings must not trigger confirmation.")).ConfigureAwait(false);
    Check(
        failures.Count == 0 && warnings.Count == 1
        && summary.Contains("Timing warning", StringComparison.Ordinal)
        && warnings[0].Contains("noisy baseline", StringComparison.Ordinal)
        && warnings[0].Contains("noisy current", StringComparison.Ordinal)
        && warnings[0].Contains("time regression", StringComparison.Ordinal),
        "Report noisy I/O and timing overruns as warnings.");

    await SaveReportAsync(current, Report(130, 106)).ConfigureAwait(false);
    var (_, mixedFailures, mixedWarnings) = await PerformanceConfirmation.ConfirmAsync(
        io,
        scratch.FullName,
        static async (_, _, _, directory) =>
        {
            await SaveReportAsync(Path.Join(directory, "baseline"), Report(100, 100, includeAllocationOnly: false)).ConfigureAwait(false);
            await SaveReportAsync(Path.Join(directory, "current"), Report(130, 106, includeAllocationOnly: false)).ConfigureAwait(false);
        }).ConfigureAwait(false);
    Check(
        mixedFailures[name] is ["allocation regression"] && mixedWarnings.Count == 3,
        "I/O warnings must preserve confirmed allocation failures across all pairs.");
    await SaveReportAsync(current, Report(0, 100)).ConfigureAwait(false);
    await MustRejectAsync(io, m => PerformanceComparison.CompareAsync(m, baseline, current), "no measurable execution time").ConfigureAwait(false);

    var child = Path.Join(AppContext.BaseDirectory, "test-performance-guard.dll");
    var log = Path.Join(scratch.FullName, "timeout.log");
    var timedOut = false;
    try
    {
        await PerformanceProcess.ExecuteAsync(["dotnet", child, "--control-child"], scratch.FullName, log, 3, CancellationToken.None).ConfigureAwait(false);
    }
    catch (TimeoutException)
    {
        timedOut = true;
    }

    var logged = await File.ReadAllTextAsync(log, CancellationToken.None).ConfigureAwait(false);
    Check(timedOut && logged.Contains("child started", StringComparison.Ordinal), "A timed-out child must stop and retain its log.");
    await Console.Out.WriteLineAsync("Performance guard controls passed.".AsMemory(), CancellationToken.None).ConfigureAwait(false);
    return 0;

    async Task RepeatAsync(JsonNode suite, int attempt, string directory, bool repeat)
    {
        attempts.Add(attempt);
        Check(
            suite["cases"]!.AsArray().Count == 1 && string.Equals(suite["filters"]![0]!.GetValue<string>(), "*Bench.Hit", StringComparison.Ordinal),
            "Confirm only the case that initially exceeded a budget.");
        await SaveReportAsync(Path.Join(directory, "baseline"), Report(100, 100, includeAllocationOnly: false)).ConfigureAwait(false);
        var milliseconds = repeat && attempt == 2 ? 130 : 100;
        await SaveReportAsync(Path.Join(directory, "current"), Report(milliseconds, 100, includeAllocationOnly: false)).ConfigureAwait(false);
    }
}
finally
{
    scratch.Delete(true);
}

static void Check(bool condition, string message)
{
    if (!condition)
        throw new InvalidOperationException(message);
}

static async Task MustRejectAsync<TState, TResult>(TState state, Func<TState, Task<TResult>> action, string fragment)
{
    try
    {
        _ = await action(state).ConfigureAwait(false);
    }
    catch (InvalidDataException error) when (error.Message.Contains(fragment, StringComparison.Ordinal))
    {
        return;
    }

    throw new InvalidOperationException($"Expected a validation failure containing {fragment}.");
}

static JsonObject Report(double time, double allocation, double error = 0, bool includeAllocationOnly = true)
{
    var report = JsonNode.Parse(string.Create(CultureInfo.InvariantCulture, $$$"""
        {"HostEnvironmentInfo":{"ProcessorName":"CPU","LogicalCoreCount":4,"Architecture":"X64","OsVersion":"Linux","RuntimeVersion":"10","DotNetCliVersion":"11","BenchmarkDotNetVersion":"0.15"},"Benchmarks":[{"Type":"Bench","Method":"Hit","Statistics":{"N":5,"OriginalValues":[{{{time}}},{{{time}}},{{{time}}},{{{time}}},{{{time}}}],"Mean":{{{time}}},"StandardError":{{{error}}}},"Memory":{"BytesAllocatedPerOperation":{{{allocation}}}}}]}
        """))!.AsObject();
    if (includeAllocationOnly)
    {
        report["Benchmarks"]!.AsArray().Add(JsonNode.Parse("""
            {"Type":"Bench","Method":"Zero","Statistics":{"N":5,"OriginalValues":[0,0,0,0,0],"Mean":0,"StandardError":0},"Memory":{"BytesAllocatedPerOperation":0}}
            """));
    }

    return report;
}

static Task SaveReportAsync(string directory, JsonObject report)
{
    var results = Directory.CreateDirectory(Path.Join(directory, "server", "results"));
    return WriteAsync(Path.Join(results.FullName, "benchmarks.json"), report);
}

static Task WriteAsync(string path, JsonNode json)
{
    return File.WriteAllTextAsync(path, json.ToJsonString(), CancellationToken.None);
}
