using System;
using System.Diagnostics;
using System.IO;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.TestKit.IO;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.E2ETests.Cluster;

/// <summary>Validates placement accounting using synthetic timestamps only.</summary>
public sealed class PlacementLoadReportTests
{
    /// <summary>Rejects summary edits even when the raw samples and digest are intact.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task ChecksSummariesAndClock(CancellationToken token)
    {
        using var root = new TempDirectory("placement-summary");
        var schedule = new PlacementSchedule(100, 4);
        await PlacementLoadReport.SaveAsync(root, schedule, Trace(schedule), token);
        var path = Path.Join(root, "placement-load.json");
        var report = await ReadAsync(root, token);
        report["frequencyHz"] = Stopwatch.Frequency + 1;
        await File.WriteAllTextAsync(path, report.ToJsonString(), token);
        _ = await Assert.That(PlacementLoadReport.VerifyAsync(root, schedule, token)).Throws<InvalidDataException>();

        report["frequencyHz"] = Stopwatch.Frequency;
        report["measurement"]!["goodput"] = 101;
        await File.WriteAllTextAsync(path, report.ToJsonString(), token);
        _ = await Assert.That(PlacementLoadReport.VerifyAsync(root, schedule, token)).Throws<InvalidDataException>();
    }

    /// <summary>Late successes contribute latency from their due time but no in-window goodput.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task LateRepliesStayInTheLatencyTail(CancellationToken token)
    {
        using var root = new TempDirectory("placement-latency");
        var schedule = new PlacementSchedule(100, 200);
        var samples = Trace(schedule);
        for (var i = samples.Length - 121; i < samples.Length; i++)
        {
            var due = samples[i].Due;
            samples[i] = samples[i] with { Started = due + (Stopwatch.Frequency / 200), Completed = due + (2 * Stopwatch.Frequency) };
        }

        await PlacementLoadReport.SaveAsync(root, schedule, samples, token);
        var report = await PlacementLoadReport.VerifyAsync(root, schedule, token);
        var measured = report["measurement"]!;
        _ = await Assert.That(report["accepted"]!.GetValue<bool>()).IsTrue();
        _ = await Assert.That(report["warmup"]!["offered"]!.GetValue<int>()).IsEqualTo(3000);
        _ = await Assert.That(measured["offered"]!.GetValue<int>()).IsEqualTo(12000);
        _ = await Assert.That(measured["succeededInWindow"]!.GetValue<int>()).IsEqualTo(11879);
        _ = await Assert.That(measured["p99Milliseconds"]!.GetValue<double>()).IsEqualTo(2000.0);
        _ = await Assert.That(measured["goodput"]!.GetValue<double>()).IsEqualTo(11879.0 / 120);
    }

    /// <summary>Refused runs retain raw samples and distinguish missed slots from ambiguous writes.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task RejectedRunRetainsDiagnostics(CancellationToken token)
    {
        using var root = new TempDirectory("placement-errors");
        var schedule = new PlacementSchedule(100, 4);
        var samples = Trace(schedule);
        samples[0] = samples[0] with { Result = PlacementLoad.Outcome.TransportFailure };
        samples[^3] = samples[^3] with { Result = PlacementLoad.Outcome.UnknownCommit };
        var cutoff = 150 * Stopwatch.Frequency;
        samples[^1] = new PlacementLoad.Sample(samples[^1].Due, cutoff, cutoff, PlacementLoad.Outcome.Missed);
        _ = await Assert.That(PlacementLoadReport.SaveAsync(root, schedule, samples, token)).Throws<InvalidDataException>();
        var report = await ReadAsync(root, token);
        var measured = report["measurement"]!;
        _ = await Assert.That(report["accepted"]!.GetValue<bool>()).IsFalse();
        _ = await Assert.That(report["warmup"]!["transportFailures"]!.GetValue<int>()).IsEqualTo(1);
        _ = await Assert.That(measured["unknownCommits"]!.GetValue<int>()).IsEqualTo(1);
        _ = await Assert.That(measured["missed"]!.GetValue<int>()).IsEqualTo(1);
        _ = await Assert.That(PlacementLoadReport.VerifyAsync(root, schedule, token)).Throws<InvalidDataException>();
        var rows = await File.ReadAllLinesAsync(Path.Join(root, "placement-load.csv"), token);
        _ = await Assert.That(rows.Length).IsEqualTo(schedule.Count + 1);
        _ = await Assert.That(rows[^1].EndsWith(",write,Missed", StringComparison.Ordinal)).IsTrue();
    }

    /// <summary>Only the exact accepted trace can substantiate a saved result.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task RejectsAlteredTraceRows(CancellationToken token)
    {
        using var root = new TempDirectory("placement-trace");
        var schedule = new PlacementSchedule(100, 4);
        await PlacementLoadReport.SaveAsync(root, schedule, Trace(schedule), token);
        var path = Path.Join(root, "placement-load.csv");
        var rows = await File.ReadAllLinesAsync(path, token);
        await File.WriteAllLinesAsync(path, rows[..^1], token);
        _ = await Assert.That(PlacementLoadReport.VerifyAsync(root, schedule, token)).Throws<InvalidDataException>();

        rows[1] = "0,0,0,0,write,Success";
        await File.WriteAllLinesAsync(path, rows, token);
        _ = await Assert.That(PlacementLoadReport.VerifyAsync(root, schedule, token)).Throws<InvalidDataException>();

        // This single legal delay does not change the reported p99.
        rows[1] = "0,0,0,1,read,Success";
        await File.WriteAllLinesAsync(path, rows, token);
        _ = await Assert.That(PlacementLoadReport.VerifyAsync(root, schedule, token)).Throws<InvalidDataException>();
    }

    /// <summary>Incomplete or impossible measurements cannot pass even with enough other successes.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task RejectsMalformedAndShortWindows(CancellationToken token)
    {
        using var root = new TempDirectory("placement-invalid");
        var schedule = new PlacementSchedule(100, 4);
        var samples = Trace(schedule);
        _ = await Assert.That(PlacementLoadReport.SaveAsync(root, schedule, samples[..^1], token)).Throws<InvalidDataException>();
        samples[^1] = samples[^1] with { Completed = 0 };
        _ = await Assert.That(PlacementLoadReport.SaveAsync(root, schedule, samples, token)).Throws<InvalidDataException>();
        var report = await ReadAsync(root, token);
        _ = await Assert.That(report["measurement"]!["invalid"]!.GetValue<int>()).IsEqualTo(1);
        var sparse = new PlacementSchedule(83, 4);
        _ = await Assert.That(PlacementLoadReport.SaveAsync(root, sparse, Trace(sparse), token)).Throws<InvalidDataException>();
    }

    private static async Task<JsonNode> ReadAsync(string directory, CancellationToken token)
    {
        var json = await File.ReadAllTextAsync(Path.Join(directory, "placement-load.json"), token);
        return JsonNode.Parse(json)!;
    }

    private static PlacementLoad.Sample[] Trace(PlacementSchedule schedule)
    {
        var samples = new PlacementLoad.Sample[schedule.Count];
        for (var i = 0; i < samples.Length; i++)
        {
            var due = schedule.DueTicks(i, Stopwatch.Frequency);
            samples[i] = new PlacementLoad.Sample(due, due, due, PlacementLoad.Outcome.Success);
        }

        return samples;
    }
}
