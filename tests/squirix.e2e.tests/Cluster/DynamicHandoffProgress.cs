using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Squirix.E2ETests.Fixtures.ProcessHosting;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;

namespace Squirix.E2ETests.Cluster;

/// <summary>Joins the boundaries independently observed in the local test processes by their committed attempt.</summary>
internal static class DynamicHandoffProgress
{
    private const string Marker = "Debug: Squirix.Server.Cluster.Handoff[4102] RangeHandoffSample ";

    internal static async Task SaveAsync(string prefix, ServerProcess[] processes, string sourceGroup, string targetGroup, CancellationToken token)
    {
        var attempts = new Dictionary<Guid, Batch>();
        foreach (var process in processes)
        {
            var output = await process.ReadOutputAsync();
            foreach (var line in output.AsSpan().EnumerateLines())
                Read(line.Trim(), attempts);
        }

        var (samples, stalls, slowest, witnessed) = Summarize(attempts.Values, sourceGroup, targetGroup);
        stalls.Sort();
        var report = new JsonObject
        {
            ["ticksPerSecond"] = Stopwatch.Frequency,
            ["sourceGroup"] = sourceGroup,
            ["targetGroup"] = targetGroup,
            ["completedSamples"] = stalls.Count,
            ["p99StallMs"] = stalls.Count == 0 ? null : stalls[(((stalls.Count * 99) + 99) / 100) - 1],
            ["slowestStallMs"] = stalls.Count == 0 ? null : stalls[^1],
            ["slowestBatch"] = slowest?.Describe(slowest.StallMs),
            ["attempts"] = samples,
        };
        await File.WriteAllTextAsync(prefix + ".batches.json", report.ToJsonString(), token);
        _ = await Assert.That(witnessed).IsTrue().Because("The seeded range must have a complete populated timeline from reservation through publication.");
    }

    internal static void Read(ReadOnlySpan<char> line, Dictionary<Guid, Batch> batches)
    {
        if (!line.StartsWith(Marker, StringComparison.Ordinal))
            return;

        var fields = line[Marker.Length..].ToString().Split(' ', StringSplitOptions.RemoveEmptyEntries);
        if (fields.Length != 7 ||
            !Guid.TryParseExact(fields[1], "N", out var source) || source == Guid.Empty ||
            !Guid.TryParseExact(fields[2], "N", out var target) || target == Guid.Empty || source == target ||
            !Guid.TryParseExact(fields[3], "N", out var attempt) || attempt == Guid.Empty ||
            !long.TryParse(fields[4], NumberStyles.None, CultureInfo.InvariantCulture, out var timestamp) || timestamp <= 0 ||
            !int.TryParse(fields[5], NumberStyles.None, CultureInfo.InvariantCulture, out var keys) ||
            !long.TryParse(fields[6], NumberStyles.None, CultureInfo.InvariantCulture, out var bytes))
            throw new InvalidDataException("A handoff sample has invalid fields.");

        if (!batches.TryGetValue(attempt, out var batch))
        {
            batch = new Batch((source, target, attempt));
            batches.Add(attempt, batch);
        }
        else if (batch.Id.Source != source || batch.Id.Target != target)
        {
            throw new InvalidDataException("The same handoff attempt names different groups.");
        }

        batch.Record(fields[0], timestamp, keys, bytes);
    }

    private static (JsonArray Samples, List<double> Stalls, Batch? Slowest, bool Witnessed) Summarize(IEnumerable<Batch> attempts, string sourceGroup, string targetGroup)
    {
        var samples = new JsonArray();
        var stalls = new List<double>();
        var witnessed = false;
        Batch? slowest = null;
        foreach (var batch in attempts)
        {
            var duration = batch.StallMs;
            JsonNode sample = batch.Describe(duration);
            samples.Add(sample);
            if (duration is not { } stall || !string.Equals(batch.Id.Source.ToString("N"), sourceGroup, StringComparison.Ordinal) ||
                !string.Equals(batch.Id.Target.ToString("N"), targetGroup, StringComparison.Ordinal))
                continue;

            stalls.Add(stall);
            if (slowest == null || stall > slowest.StallMs.GetValueOrDefault())
                slowest = batch;

            witnessed |= batch is { Keys: > 0, Bytes: > 0 };
        }

        return (samples, stalls, slowest, witnessed);
    }

    internal sealed class Batch
    {
        private readonly JsonArray _limitedPlans = [];
        private long _begun;
        private long _targetReady;
        private long _decision;
        private long _targetApplied;
        private long _sourceRetired;
        private long _sourceReleased;
        private long _frozen;
        private long _sealed;
        private long _aborted;

        internal Batch((Guid Source, Guid Target, Guid Attempt) id)
        {
            Id = id;
        }

        internal (Guid Source, Guid Target, Guid Attempt) Id { get; }

        internal long Activated { get; private set; }

        internal int Keys { get; private set; }

        internal long Bytes { get; private set; }

        /// <summary>Gets the measured stall when the observed phases are ordered, even if retirement or release failed.</summary>
        internal double? StallMs =>
            _aborted == 0 && _begun > 0 && _begun <= _frozen && _frozen <= _sealed &&
            _sealed <= _targetReady && _targetReady <= _decision && _decision <= _targetApplied &&
            _targetApplied <= Activated && Activated > _frozen
                ? Stopwatch.GetElapsedTime(_frozen, Activated).TotalMilliseconds
                : null;

        internal void Record(string phase, long timestamp, int keys, long bytes)
        {
            switch (phase)
            {
                case "limited-plan-budget":
                    if (keys <= 0 || bytes <= 0)
                        throw new InvalidDataException("A limited handoff plan requires positive key and byte budgets.");

                    JsonNode budget = new JsonObject { ["at"] = timestamp, ["maxKeys"] = keys, ["maxBytes"] = bytes };
                    _limitedPlans.Add(budget);
                    break;
                case "frozen":
                    _frozen = Earliest(_frozen, timestamp);
                    break;
                case "image":
                    if (_sealed != 0 && (Keys != keys || Bytes != bytes))
                        throw new InvalidDataException("The same transfer attempt produced conflicting image totals.");
                    _sealed = Earliest(_sealed, timestamp);
                    Keys = keys;
                    Bytes = bytes;
                    break;
                case "activated":
                    Activated = Earliest(Activated, timestamp);
                    break;
                case "aborted":
                    _aborted = Earliest(_aborted, timestamp);
                    break;
                case "begun":
                    _begun = Earliest(_begun, timestamp);
                    break;
                case "target-ready":
                    _targetReady = Earliest(_targetReady, timestamp);
                    break;
                case "decision":
                    _decision = Earliest(_decision, timestamp);
                    break;
                case "target-applied":
                    _targetApplied = Earliest(_targetApplied, timestamp);
                    break;
                case "source-retired":
                    _sourceRetired = Earliest(_sourceRetired, timestamp);
                    break;
                case "source-released":
                    _sourceReleased = Earliest(_sourceReleased, timestamp);
                    break;
                default:
                    throw new InvalidDataException("A handoff sample has an unknown phase.");
            }
        }

        internal JsonObject Describe(double? duration) => new()
        {
            ["sourceGroup"] = Id.Source.ToString("N"),
            ["targetGroup"] = Id.Target.ToString("N"),
            ["attempt"] = Id.Attempt.ToString("N"),
            ["limitedPlans"] = _limitedPlans.DeepClone(),
            ["frozenAt"] = _frozen > 0 ? _frozen : null,
            ["sealedAt"] = _sealed > 0 ? _sealed : null,
            ["activatedAt"] = Activated > 0 ? Activated : null,
            ["abortedAt"] = _aborted > 0 ? _aborted : null,
            ["keys"] = _sealed > 0 ? Keys : null,
            ["bytes"] = _sealed > 0 ? Bytes : null,
            ["stallMs"] = duration,
            ["boundaries"] = new JsonObject
            {
                ["begun"] = _begun > 0 ? _begun : null,
                ["target-ready"] = _targetReady > 0 ? _targetReady : null,
                ["decision"] = _decision > 0 ? _decision : null,
                ["target-applied"] = _targetApplied > 0 ? _targetApplied : null,
                ["source-retired"] = _sourceRetired > 0 ? _sourceRetired : null,
                ["source-released"] = _sourceReleased > 0 ? _sourceReleased : null,
            },
        };

        private static long Earliest(long current, long timestamp) => current > 0 ? Math.Min(current, timestamp) : timestamp;
    }
}
