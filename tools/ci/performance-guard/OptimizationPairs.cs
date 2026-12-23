using System;
using System.Buffers;
using System.Collections.Generic;
using System.IO;

namespace Squirix.Tools;

/// <summary>Evaluates targeted trials only. Existing guard sampling and confirmation policies remain separate.</summary>
internal static class OptimizationPairs
{
    private static readonly SearchValues<char> HexDigits = SearchValues.Create("0123456789abcdef");

    internal static bool[] Order(int seed)
    {
        // Select one of the six balanced permutations using the predeclared seed.
        return Math.Abs(seed % 6) switch
        {
            0 => [true, false, false, true],
            1 => [false, true, true, false],
            2 => [true, true, false, false],
            3 => [false, false, true, true],
            4 => [true, false, true, false],
            _ => [false, true, false, true],
        };
    }

    internal static void Validate(OptimizationPlan plan)
    {
        if (!Hex(plan.Parent, 40) || !Hex(plan.Candidate, 40) || string.Equals(plan.Parent, plan.Candidate, StringComparison.Ordinal) ||
            !Hex(plan.InputHash, 64) || plan.Metric is not ("ns/op" or "B/op" or "ops/s") || plan.UncertaintyPercent is < 0 or >= 100)
            throw new InvalidDataException("Expected two distinct revisions, an input digest, a supported metric and valid uncertainty.");
    }

    internal static bool Improved(OptimizationPlan plan, OptimizationSample[] samples)
    {
        Validate(plan);
        var order = Order(plan.Seed);
        if (samples.Length != order.Length * 2)
            throw new InvalidDataException("Require exactly four complete pairs in recorded order.");

        var runs = new HashSet<string>(StringComparer.Ordinal);
        var margin = Math.Max(2m, plan.UncertaintyPercent) / 100m;
        var improved = true;
        for (var i = 0; i < order.Length; i++)
        {
            var parent = Read(samples[(2 * i) + (order[i] ? 0 : 1)], plan.Parent);
            var candidate = Read(samples[(2 * i) + (order[i] ? 1 : 0)], plan.Candidate);

            // Inspect later rows even if an early pair is ineffective. Missing evidence is a different outcome.
            improved &= string.Equals(plan.Metric, "ops/s", StringComparison.Ordinal)
                ? candidate > parent * (1m + margin)
                : candidate < parent * (1m - margin);
        }

        return improved;

        decimal Read(OptimizationSample? sample, string revision)
        {
            if (sample == null)
                throw new InvalidDataException("Missing trial.");

            var throughput = string.Equals(plan.Metric, "ops/s", StringComparison.Ordinal);
            var invalid = string.IsNullOrWhiteSpace(sample.Run) || !runs.Add(sample.Run) ||
                !string.Equals(sample.Revision, revision, StringComparison.Ordinal) ||
                !string.Equals(sample.InputHash, plan.InputHash, StringComparison.Ordinal) ||
                sample.WarmupSeconds != 30 || sample.Seconds != 120 || sample.Completed < 10_000 ||
                sample.Value < 0 || (sample.Value == 0 && !string.Equals(plan.Metric, "B/op", StringComparison.Ordinal)) || !sample.Correct || !sample.GuardsPassed ||
                (throughput && sample.Value != Math.Round(sample.Completed / 120m, 6, MidpointRounding.ToEven));

            // Compare exact counts over equal windows. Rounded rates can turn a tie into a gain.
            var measured = throughput ? sample.Completed : sample.Value;
            return invalid
                ? throw new InvalidDataException("Invalid, failed, missing or incomparable optimization trial.")
                : measured;
        }
    }

    private static bool Hex(string? value, int length) =>
        value?.Length == length && !value.AsSpan().ContainsAnyExcept(HexDigits);
}
