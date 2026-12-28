using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Squirix.RegisterTestKit;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;

namespace Squirix.Testing.ClusterHosting.Cluster;

/// <summary>Measures native client operation intervals already recorded by the independent history checker.</summary>
internal static class DynamicHandoffTiming
{
    internal static async Task SaveAsync(
        string prefix,
        RegisterHistory history,
        (long Start, long Join, long Cutover, long Fault, long Exited, long Recovered) timing,
        (string Moving, string Stationary) keys,
        CancellationToken token)
    {
        var (writes, reads, _, _) = history.Snapshot();
        var artifacts = (Writes: writes, Reads: reads);
        var after = Stopwatch.GetTimestamp();
        var result = new JsonObject
        {
            ["frequency"] = Stopwatch.Frequency,
            ["workloadStartedAt"] = timing.Start,
            ["joinAt"] = timing.Join,
            ["cutoverAt"] = timing.Cutover,
            ["faultAt"] = timing.Fault,
            ["exitedAt"] = timing.Exited,
            ["authorityObservedAt"] = timing.Recovered,
            ["authorityObservedMs"] = Stopwatch.GetElapsedTime(timing.Fault, timing.Recovered).TotalMilliseconds,
            ["beforeJoin"] = await ReportAsync(artifacts, keys, (timing.Start, timing.Join)),
            ["duringJoin"] = await ReportAsync(artifacts, keys, (timing.Join, timing.Cutover)),
            ["afterCutover"] = await ReportAsync(artifacts, keys, (timing.Cutover, timing.Fault)),
            ["afterRecovery"] = await ReportAsync(artifacts, keys, (timing.Recovered, after)),
            ["firstSuccessfulReadMs"] = FirstRecoveredRead(reads, keys.Moving, timing.Fault, timing.Exited),
        };
        await File.WriteAllTextAsync(prefix + ".timing.json", result.ToJsonString(), token);
    }

    private static double FirstRecoveredRead(RegisterRead[] reads, string key, long fault, long exited)
    {
        var first = long.MaxValue;
        foreach (var read in reads)
        {
            if (read.Start >= exited && read.Observed > 0 && string.Equals(read.Key, key, StringComparison.Ordinal))
                first = Math.Min(first, read.End);
        }

        return first < long.MaxValue
            ? Stopwatch.GetElapsedTime(fault, first).TotalMilliseconds
            : throw new InvalidDataException("The moving register has no successful read after abrupt leader exit.");
    }

    private static double? Percentile(List<double> sorted, int percentile) => sorted.Count == 0 ? null : sorted[(((sorted.Count * percentile) + 99) / 100) - 1];

    private static async Task<JsonObject> ReportAsync(
        (RegisterWrite[] Writes, RegisterRead[] Reads) history,
        (string Moving, string Stationary) keys,
        (long Start, long End) window)
    {
        var (movingReads, movingWrites, moving) = Summarize(history, keys.Moving, window);
        var (stationaryReads, stationaryWrites, stationary) = Summarize(history, keys.Stationary, window);
        _ = await Assert.That(movingReads).IsGreaterThan(0);
        _ = await Assert.That(movingWrites).IsGreaterThan(0);
        _ = await Assert.That(stationaryReads).IsGreaterThan(0);
        _ = await Assert.That(stationaryWrites).IsGreaterThan(0);
        return new JsonObject { ["moving"] = moving, ["stationary"] = stationary };
    }

    private static (int Reads, int Writes, JsonObject Details) Summarize((RegisterWrite[] Writes, RegisterRead[] Reads) history, string key, (long Start, long End) window)
    {
        var readTimes = new List<double>();
        var writeTimes = new List<double>();
        var ambiguous = 0;
        foreach (var read in history.Reads)
        {
            if (read.Start >= window.Start && read.End <= window.End && read.Observed > 0 && string.Equals(read.Key, key, StringComparison.Ordinal))
                readTimes.Add(Stopwatch.GetElapsedTime(read.Start, read.End).TotalMilliseconds);
        }

        foreach (var write in history.Writes)
        {
            if (write.Start < window.Start || write.End > window.End || !string.Equals(write.Key, key, StringComparison.Ordinal))
                continue;

            if (write.Acked)
                writeTimes.Add(Stopwatch.GetElapsedTime(write.Start, write.End).TotalMilliseconds);
            else
                ambiguous++;
        }

        readTimes.Sort();
        writeTimes.Sort();
        return (readTimes.Count, writeTimes.Count, new JsonObject
        {
            ["reads"] = readTimes.Count,
            ["writes"] = writeTimes.Count,
            ["ambiguousWrites"] = ambiguous,
            ["readsP50Ms"] = Percentile(readTimes, 50),
            ["readsP95Ms"] = Percentile(readTimes, 95),
            ["readsP99Ms"] = Percentile(readTimes, 99),
            ["writesP50Ms"] = Percentile(writeTimes, 50),
            ["writesP95Ms"] = Percentile(writeTimes, 95),
            ["writesP99Ms"] = Percentile(writeTimes, 99),
            ["writesPerSecond"] = writeTimes.Count / Stopwatch.GetElapsedTime(window.Start, window.End).TotalSeconds,
        });
    }
}
