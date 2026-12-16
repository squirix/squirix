using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Runtime.InteropServices;
using System.Text.Json.Nodes;
using System.Threading.Tasks;

namespace Squirix.Tools;

/// <summary>Confirms regressions in two of three independent pairs of benchmark processes.</summary>
internal static class PerformanceConfirmation
{
    private const string TimeRegression = "time regression";
    private const string AllocationRegression = "allocation regression";

    /// <summary>Runs confirmation pairs for cases that exceeded a budget and reports the final verdicts.</summary>
    /// <param name="manifest">The original manifest.</param>
    /// <param name="reports">The directory containing the initial measurements.</param>
    /// <param name="runPair">Runs one suite in the specified confirmation pair.</param>
    /// <returns>The original and confirmation reports and the final failures.</returns>
    internal static async Task<(string Markdown, SortedDictionary<string, List<string>> Failures, List<string> Warnings)> ConfirmAsync(
        JsonObject manifest, string reports, Func<int, JsonNode, int, string, Task> runPair)
    {
        var (initialMarkdown, initial, initialHost, warnings) = await ComparePairAsync(manifest, reports).ConfigureAwait(false);
        var suspects = new HashSet<string>(StringComparer.Ordinal);
        foreach (var (name, reasons) in initial)
        {
            if (reasons.Contains(TimeRegression) || reasons.Contains(AllocationRegression))
                _ = suspects.Add(name);
        }

        if (suspects.Count == 0)
            return (initialMarkdown, initial, warnings);

        var suites = SelectSuites(manifest["suites"]!.AsArray(), suspects);
        var subset = manifest.DeepClone().AsObject();
        var selectedSuites = new JsonArray();
        foreach (var suite in suites.Values)
            selectedSuites.Insert(selectedSuites.Count, suite);

        subset["suites"] = selectedSuites;
        var attempts = new SortedDictionary<string, List<string>>[3];
        attempts[0] = initial;
        var sections = new List<string>
        {
            initialMarkdown,
            "### Independent process confirmation\n",
            "Three pairs; a regression requires the same budget to be exceeded in at least two pairs. "
                + "Pair 2 reverses the original order; pair 3 restores it. "
                + "Invalid reports and noisy strict timings fail the guard.\n",
        };
        for (var attempt = 2; attempt <= 3; attempt++)
        {
            var directory = Path.Join(reports, string.Create(CultureInfo.InvariantCulture, $"confirmation-{attempt}"));
            foreach (var (index, suite) in suites)
                await runPair(index, suite, attempt, directory).ConfigureAwait(false);

            var (markdown, repeated, host, repeatedWarnings) = await ComparePairAsync(subset, directory).ConfigureAwait(false);
            ValidateHost(initialHost, host);
            warnings.AddRange(repeatedWarnings);
            sections.Add(string.Create(CultureInfo.InvariantCulture, $"#### Pair {attempt}\n"));
            sections.Add(markdown);
            attempts[attempt - 1] = repeated;
        }

        var final = new SortedDictionary<string, List<string>>(StringComparer.Ordinal);
        sections.AddRange(["### Final verdict\n", "| Benchmark | Verdict |", "|---|---|"]);
        foreach (var (name, reasons) in initial)
        {
            var verdictReasons = new SortedSet<string>(reasons, StringComparer.Ordinal);
            _ = verdictReasons.Remove(AllocationRegression);
            _ = verdictReasons.Remove(TimeRegression);
            var details = "initial measurement failed validation";
            if (suspects.Contains(name))
            {
                var allocation = 0;
                var time = 0;
                for (var i = 0; i < attempts.Length; i++)
                {
                    if (!attempts[i].TryGetValue(name, out var attemptReasons))
                        continue;

                    foreach (var reason in CollectionsMarshal.AsSpan(attemptReasons))
                    {
                        switch (reason)
                        {
                            case AllocationRegression:
                                allocation++;
                                break;
                            case TimeRegression:
                                time++;
                                break;
                            default:
                                _ = verdictReasons.Add(reason);
                                break;
                        }
                    }
                }

                if (allocation >= 2)
                    _ = verdictReasons.Add(AllocationRegression);
                if (time >= 2)
                    _ = verdictReasons.Add(TimeRegression);

                details = string.Create(CultureInfo.InvariantCulture, $"allocation regression: {allocation}/3; time regression: {time}/3");
            }

            var verdict = verdictReasons.Count == 0 ? "regression not confirmed" : string.Join(", ", verdictReasons);
            sections.Add($"| {name} | {verdict}; {details} |");
            if (verdictReasons.Count > 0)
                final.Add(name, [.. verdictReasons]);
        }

        return (string.Join('\n', sections) + "\n", final, warnings);
    }

    private static Task<(string Markdown, SortedDictionary<string, List<string>> Failures, JsonArray Host, List<string> Warnings)> ComparePairAsync(
        JsonObject manifest, string directory) =>
        PerformanceComparison.CompareAsync(manifest, Path.Join(directory, "baseline"), Path.Join(directory, "current"));

    private static SortedDictionary<int, JsonObject> SelectSuites(JsonArray suites, HashSet<string> suspects)
    {
        var selection = new SortedDictionary<int, JsonObject>();
        for (var index = 0; index < suites.Count; index++)
        {
            var suite = suites[index]!;
            var cases = new JsonArray();
            var filters = new JsonArray();
            foreach (var @case in suite["cases"]!.AsArray())
            {
                var name = @case!["name"]!.GetValue<string>();
                if (!suspects.Contains(name))
                    continue;

                cases.Add(@case.DeepClone());

                // BenchmarkDotNet filter names and report keys format parameter values differently.
                JsonNode? filter = "*" + name.Replace("=", ": ", StringComparison.Ordinal).Replace("&", ", ", StringComparison.Ordinal);
                filters.Add(filter);
            }

            if (cases.Count > 0)
            {
                var selected = suite.DeepClone().AsObject();
                selected["cases"] = cases;
                selected["filters"] = filters;
                selection.Add(index, selected);
            }
        }

        return selection;
    }

    private static void ValidateHost(JsonArray first, JsonArray repeated)
    {
        if (!JsonNode.DeepEquals(first, repeated))
            throw new InvalidDataException("Confirmation must use the initial host, SDK and runtime.");
    }
}
