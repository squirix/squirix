using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;

namespace Squirix.E2ETests.Cluster;

/// <summary>Retains every offered slot and validates the measured window before accepting the run.</summary>
internal static class PlacementLoadReport
{
    private const int MinimumSuccesses = 10_000;

    internal static async Task SaveAsync(
        string directory, PlacementSchedule schedule, PlacementLoad.Sample[] samples, CancellationToken token)
    {
        _ = Directory.CreateDirectory(directory);
        await SaveSlotsAsync(Path.Join(directory, "placement-load.csv"), schedule, samples, token);
        var warmup = Summarize(schedule, samples, 0, schedule.WarmupCount, 30, out var warmed);
        var measurement = Summarize(schedule, samples, schedule.WarmupCount, schedule.Count, 120, out var measured);
        var accepted = samples.Length == schedule.Count && warmed && measured;
        var report = new JsonObject
        {
            ["frequencyHz"] = Stopwatch.Frequency,
            ["workers"] = schedule.Workers,
            ["recorded"] = samples.Length,
            ["warmup"] = warmup,
            ["measurement"] = measurement,
            ["accepted"] = accepted,
        };
        await File.WriteAllTextAsync(Path.Join(directory, "placement-load.json"), report.ToJsonString(), token);
        if (!accepted)
            throw new InvalidDataException("Placement load failed the schedule or sample requirements. See placement-load.json.");
    }

    private static async Task SaveSlotsAsync(
        string path, PlacementSchedule schedule, PlacementLoad.Sample[] samples, CancellationToken token)
    {
        await using var writer = new StreamWriter(path);
        await writer.WriteLineAsync("index,due,started,completed,operation,result".AsMemory(), token);
        for (var i = 0; i < samples.Length; i++)
        {
            var sample = samples[i];
            var operation = string.Empty;
            if (i < schedule.Count)
                operation = schedule.IsWrite(i) ? "write" : "read";

            var row = string.Create(CultureInfo.InvariantCulture, $"{i},{sample.Due},{sample.Started},{sample.Completed},{operation},{sample.Result}");
            await writer.WriteLineAsync(row.AsMemory(), token);
        }
    }

    private static JsonObject Summarize(
        PlacementSchedule schedule, ReadOnlySpan<PlacementLoad.Sample> samples, int first, int end, int seconds, out bool accepted)
    {
        var cutoff = (first == 0 ? 30 : 150) * Stopwatch.Frequency;
        var window = new Window { Invalid = end - Math.Clamp(samples.Length, first, end) };
        for (var i = first; i < Math.Min(end, samples.Length); i++)
        {
            if (Valid(schedule, samples, i))
                window.Add(in samples[i], cutoff);
            else
                window.Invalid++;
        }

        accepted = window.Accepted(first == 0);
        return window.Report(end - first, seconds);
    }

    private static bool Valid(PlacementSchedule schedule, ReadOnlySpan<PlacementLoad.Sample> samples, int index)
    {
        ref readonly var sample = ref samples[index];
        if (sample.Due != schedule.DueTicks(index, Stopwatch.Frequency) ||
            sample.Started < sample.Due || sample.Completed < sample.Started ||
            (index >= schedule.Workers && samples[index - schedule.Workers].Completed > sample.Started))
            return false;

        var cutoff = schedule.Workers < schedule.Count - index
            ? schedule.DueTicks(index + schedule.Workers, Stopwatch.Frequency)
            : 150 * Stopwatch.Frequency;
        var issued = sample.Result == PlacementLoad.Outcome.Success ||
            sample.Result == PlacementLoad.Outcome.TransportFailure ||
            (sample.Result == PlacementLoad.Outcome.UnknownCommit && schedule.IsWrite(index));
        return sample.Result == PlacementLoad.Outcome.Missed
            ? sample.Started >= cutoff && sample.Completed == sample.Started
            : sample.Started < cutoff && issued;
    }

    private sealed class Window
    {
        private readonly List<long> _latencies = [];
        private int _completed;
        private int _succeeded;
        private int _missed;
        private int _errors;
        private int _unknown;

        internal int Invalid { get; set; }

        internal void Add(in PlacementLoad.Sample sample, long cutoff)
        {
            if (sample.Result == PlacementLoad.Outcome.Missed)
            {
                _missed++;
                return;
            }

            var inside = sample.Completed < cutoff;
            if (inside)
                _completed++;

            if (sample.Result == PlacementLoad.Outcome.TransportFailure)
            {
                _errors++;
            }
            else if (sample.Result == PlacementLoad.Outcome.UnknownCommit)
            {
                _unknown++;
            }
            else
            {
                _latencies.Add(sample.Completed - sample.Due);
                if (inside)
                    _succeeded++;
            }
        }

        internal bool Accepted(bool warmup) =>
            Invalid == 0 && _missed == 0 && _errors == 0 && _unknown == 0 && (warmup || _succeeded >= MinimumSuccesses);

        internal JsonObject Report(int offered, int seconds) =>
            new()
            {
                ["seconds"] = seconds,
                ["offered"] = offered,
                ["completedInWindow"] = _completed,
                ["succeeded"] = _latencies.Count,
                ["succeededInWindow"] = _succeeded,
                ["missed"] = _missed,
                ["transportFailures"] = _errors,
                ["unknownCommits"] = _unknown,
                ["invalid"] = Invalid,
                ["goodput"] = _succeeded / double.CreateChecked(seconds),
                ["p99Milliseconds"] = Percentile(_latencies),
            };

        private static double? Percentile(List<long> latencies)
        {
            if (latencies.Count == 0)
                return null;

            latencies.Sort();
            var index = latencies.Count - 1 - (latencies.Count / 100);
            return latencies[index] * 1000.0 / Stopwatch.Frequency;
        }
    }
}
