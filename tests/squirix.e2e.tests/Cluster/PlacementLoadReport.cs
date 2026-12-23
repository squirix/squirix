using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Security.Cryptography;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;

namespace Squirix.E2ETests.Cluster;

/// <summary>Retains every offered slot and validates the measured window before accepting the run.</summary>
internal static class PlacementLoadReport
{
    private const string Header = "index,due,started,completed,operation,result";
    private const int MinimumSuccesses = 10_000;

    internal static async Task SaveAsync(
        string directory, PlacementSchedule schedule, PlacementLoad.Sample[] samples, CancellationToken token)
    {
        _ = Directory.CreateDirectory(directory);
        await SaveSlotsAsync(Path.Join(directory, "placement-load.csv"), schedule, samples, token);
        await using Stream raw = File.OpenRead(Path.Join(directory, "placement-load.csv"));
        var digest = Convert.ToHexString(await SHA256.HashDataAsync(raw, token));
        var report = BuildReport(schedule, samples, digest, out var accepted);
        await File.WriteAllTextAsync(Path.Join(directory, "placement-load.json"), report.ToJsonString(), token);
        if (!accepted)
            throw new InvalidDataException("Placement load failed the schedule or sample requirements. See placement-load.json.");
    }

    internal static async Task<JsonObject> VerifyAsync(string directory, PlacementSchedule schedule, CancellationToken token)
    {
        var text = await File.ReadAllTextAsync(Path.Join(directory, "placement-load.json"), token);
        var saved = ParseReport(text);
        if (saved["frequencyHz"] is not JsonValue value || !value.TryGetValue<long>(out var frequency) || frequency != Stopwatch.Frequency)
            throw new InvalidDataException("Incompatible placement clock frequency.");

        await using Stream raw = File.OpenRead(Path.Join(directory, "placement-load.csv"));
        var digest = Convert.ToHexString(await SHA256.HashDataAsync(raw, token));
        raw.Position = 0;
        using var reader = new StreamReader(raw, leaveOpen: true);
        if (!string.Equals(await reader.ReadLineAsync(token), Header, StringComparison.Ordinal))
            throw new InvalidDataException("Invalid placement trace header.");

        var samples = new PlacementLoad.Sample[schedule.Count];
        for (var index = 0; index < samples.Length; index++)
        {
            var line = await reader.ReadLineAsync(token);
            samples[index] = ParseSlot(line, schedule, index);
        }

        if (await reader.ReadLineAsync(token) != null)
            throw new InvalidDataException("Unexpected trailing placement samples.");

        var expected = BuildReport(schedule, samples, digest, out var accepted);
        return accepted && JsonNode.DeepEquals(saved, expected)
            ? expected
            : throw new InvalidDataException("Invalid placement trace or mismatched placement summary.");
    }

    private static JsonObject ParseReport(string text)
    {
        try
        {
            if (JsonNode.Parse(text, documentOptions: new JsonDocumentOptions { AllowDuplicateProperties = false }) is JsonObject report)
                return report;
        }
        catch (JsonException error)
        {
            throw new InvalidDataException("Malformed placement summary.", error);
        }

        throw new InvalidDataException("Expected a placement summary object.");
    }

    private static PlacementLoad.Sample ParseSlot(string? line, PlacementSchedule schedule, int index)
    {
        var row = line.AsSpan();
        Span<Range> fields = stackalloc Range[7];
        if (row.Split(fields, ',') != 6 ||
            Number(row[fields[0]]) != index ||
            !row[fields[4]].SequenceEqual(schedule.IsWrite(index) ? "write" : "read"))
            throw new InvalidDataException("Invalid placement sample row or operation.");

        var result = row[fields[5]] switch
        {
            "Success" => PlacementLoad.Outcome.Success,
            "Missed" => PlacementLoad.Outcome.Missed,
            "TransportFailure" => PlacementLoad.Outcome.TransportFailure,
            "UnknownCommit" => PlacementLoad.Outcome.UnknownCommit,
            _ => throw new InvalidDataException("Invalid placement outcome."),
        };
        return new PlacementLoad.Sample(Number(row[fields[1]]), Number(row[fields[2]]), Number(row[fields[3]]), result);
    }

    private static long Number(ReadOnlySpan<char> text)
    {
        return (text.Length <= 1 || text[0] != '0') && long.TryParse(text, NumberStyles.None, CultureInfo.InvariantCulture, out var number)
            ? number
            : throw new InvalidDataException("Invalid placement timestamp or index.");
    }

    private static JsonObject BuildReport(PlacementSchedule schedule, PlacementLoad.Sample[] samples, string digest, out bool accepted)
    {
        var warmup = Summarize(schedule, samples, 0, schedule.WarmupCount, 30, out var warmed);
        var measurement = Summarize(schedule, samples, schedule.WarmupCount, schedule.Count, 120, out var measured);
        accepted = samples.Length == schedule.Count && warmed && measured;
        return new JsonObject
        {
            ["csvSha256"] = digest,
            ["frequencyHz"] = Stopwatch.Frequency,
            ["workers"] = schedule.Workers,
            ["recorded"] = samples.Length,
            ["warmup"] = warmup,
            ["measurement"] = measurement,
            ["accepted"] = accepted,
        };
    }

    private static async Task SaveSlotsAsync(
        string path, PlacementSchedule schedule, PlacementLoad.Sample[] samples, CancellationToken token)
    {
        await using var writer = new StreamWriter(path);
        await writer.WriteLineAsync(Header.AsMemory(), token);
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
