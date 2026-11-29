#:property TargetFramework=net10.0
#:property PublishAot=false
#:property UseAppHost=false
#:property ImplicitUsings=disable

using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Runtime.InteropServices;
using System.Text.Encodings.Web;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;

var write = args.Length >= 3 && string.Equals(args[1], "--write", StringComparison.Ordinal);
if (!write && args.Length != 2)
{
    await ErrorAsync("Expected a baseline file and an artifacts directory, or a baseline file, --write, and one or more artifacts directories.").ConfigureAwait(false);
    return 2;
}

var runs = new List<Dictionary<string, long>>();
for (var i = write ? 2 : 1; i < args.Length; i++)
{
    var artifacts = args[i];
    var run = await ReadResultsAsync(artifacts).ConfigureAwait(false);
    if (run.Count == 0)
    {
        await ErrorAsync($"No benchmark results with allocation data under {artifacts}/results.").ConfigureAwait(false);
        return 1;
    }

    runs.Add(run);
}

var baselinePath = args[0];
var baseline = JsonNode.Parse(await File.ReadAllTextAsync(baselinePath, CancellationToken.None).ConfigureAwait(false))!.AsObject();
var expected = baseline["bytesPerOperation"]!.AsObject();
var results = runs[0];
if (write)
{
    var names = new SortedSet<string>(results.Keys, StringComparer.Ordinal);
    foreach (var run in runs)
    {
        if (!names.SetEquals(run.Keys))
        {
            await ErrorAsync("The runs measured different benchmarks.").ConfigureAwait(false);
            return 1;
        }
    }

    var dropped = new SortedSet<string>(StringComparer.Ordinal);
    foreach (var (name, _) in expected)
    {
        if (!names.Contains(name))
            _ = dropped.Add(name);
    }

    if (dropped.Count != 0)
    {
        await ErrorAsync($"The runs did not measure {string.Join(", ", dropped)}; remove a case from the baseline by hand when it is dropped on purpose.").ConfigureAwait(false);
        return 1;
    }

    var means = new JsonObject();
    foreach (var name in names)
    {
        double total = 0;
        foreach (var run in CollectionsMarshal.AsSpan(runs))
            total += run[name];

        means[name] = long.CreateChecked(Math.Round(total / runs.Count, MidpointRounding.ToEven));
    }

    baseline["bytesPerOperation"] = means;
    var buffer = new MemoryStream();
    await using var bufferScope = buffer.ConfigureAwait(false);
    var writer = new Utf8JsonWriter(buffer, new JsonWriterOptions { Indented = true, Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping });
    await using (writer.ConfigureAwait(false))
        baseline.WriteTo(writer);

    buffer.WriteByte(10);
    await File.WriteAllBytesAsync(baselinePath, buffer.ToArray(), CancellationToken.None).ConfigureAwait(false);
    await OutputAsync(string.Create(CultureInfo.InvariantCulture, $"Wrote the mean of {runs.Count} run(s) for {names.Count} benchmarks to {baselinePath}.")).ConfigureAwait(false);
    return 0;
}

var tolerance = double.Parse(baseline["tolerance"]!.ToString(), CultureInfo.InvariantCulture);
var failures = new List<string>();
var lines = new List<string>
{
    $"### {baseline["title"]?.ToString() ?? "Wire allocation guard"}",
    string.Empty,
    string.Create(CultureInfo.InvariantCulture, $"Tolerance: {tolerance:0%} over the baseline in `{baselinePath}`."),
    string.Empty,
    "| Benchmark | Baseline (B/op) | Current (B/op) | Change | Result |",
    "|---|---:|---:|---:|---|",
};

var measuredNames = new SortedSet<string>(results.Keys, StringComparer.Ordinal);
foreach (var (name, _) in expected)
    _ = measuredNames.Add(name);

foreach (var name in measuredNames)
{
    if (expected[name] is not JsonNode baselineValue)
    {
        failures.Add($"{name} has no baseline.");
        lines.Add(string.Create(CultureInfo.InvariantCulture, $"| {name} | - | {results[name]} | - | no baseline |"));
        continue;
    }

    var allocated = baselineValue.GetValue<long>();
    if (!results.TryGetValue(name, out var current))
    {
        failures.Add($"{name} was not measured.");
        lines.Add(string.Create(CultureInfo.InvariantCulture, $"| {name} | {allocated} | - | - | not measured |"));
        continue;
    }

    var zeroBaselineChange = current == 0 ? 0 : double.PositiveInfinity;
    var change = allocated == 0 ? zeroBaselineChange : (double.CreateChecked(current) / allocated) - 1;
    var percent = double.IsPositiveInfinity(change) ? "+inf%" : string.Create(CultureInfo.InvariantCulture, $"{change:+0.0%;-0.0%;+0.0%}");
    var verdict = "ok";
    if (change > tolerance)
    {
        verdict = "regression";
        failures.Add(string.Create(CultureInfo.InvariantCulture, $"{name} allocates {current} B/op, {percent} over the baseline of {allocated} B/op."));
    }
    else if (change < -tolerance)
    {
        verdict = "improved, lower the baseline";
    }

    lines.Add(string.Create(CultureInfo.InvariantCulture, $"| {name} | {allocated} | {current} | {percent} | {verdict} |"));
}

if (failures.Count > 0)
{
    lines.Add(string.Empty);
    lines.Add("To accept new allocations, rerun this script with `--write` on the results of the CI run and commit the baseline.");
}

var markdown = string.Join('\n', lines) + "\n";
await OutputAsync(markdown).ConfigureAwait(false);
var summary = Environment.GetEnvironmentVariable("GITHUB_STEP_SUMMARY");
if (!string.IsNullOrEmpty(summary))
    await File.AppendAllTextAsync(summary, markdown, CancellationToken.None).ConfigureAwait(false);

foreach (var failure in failures)
    await ErrorAsync(failure).ConfigureAwait(false);

return failures.Count == 0 ? 0 : 1;

static Task ErrorAsync(string message)
{
    return Console.Error.WriteLineAsync(message.AsMemory(), CancellationToken.None);
}

static Task OutputAsync(string message)
{
    return Console.Out.WriteLineAsync(message.AsMemory(), CancellationToken.None);
}

static async Task<Dictionary<string, long>> ReadResultsAsync(string artifacts)
{
    var measurements = new Dictionary<string, long>(StringComparer.Ordinal);
    var directory = Path.Join(artifacts, "results");
    foreach (var path in Directory.Exists(directory) ? Directory.GetFiles(directory, "*.json") : [])
    {
        var report = JsonNode.Parse(await File.ReadAllTextAsync(path, CancellationToken.None).ConfigureAwait(false));
        foreach (var benchmark in report?["Benchmarks"]?.AsArray() ?? [])
        {
            if (benchmark?["Memory"]?["BytesAllocatedPerOperation"] is JsonNode value)
            {
                var parameters = benchmark["Parameters"]?.ToString();
                var suffix = string.IsNullOrEmpty(parameters) ? string.Empty : $"({parameters})";
                measurements[$"{benchmark["Type"]}.{benchmark["Method"]}{suffix}"] = long.CreateChecked(value.GetValue<double>());
            }
        }
    }

    return measurements;
}
