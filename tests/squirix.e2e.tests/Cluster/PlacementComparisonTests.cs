using System;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Text;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.TestKit.IO;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.E2ETests.Cluster;

/// <summary>Checks matrix comparability with recorded synthetic slots only.</summary>
public sealed class PlacementComparisonTests
{
    /// <summary>Every cell must share its manifest and machine, and only automatic placement can move.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task RejectsIncomparableCells(CancellationToken token)
    {
        using var root = new TempDirectory("placement-matrix");
        var manifest = Manifest();
        var machine = new JsonObject { ["revision"] = new string('a', 40), ["cpu"] = "fixture" };
        var schedule = new PlacementSchedule(100, 4);
        var samples = new PlacementLoad.Sample[schedule.Count];
        for (var index = 0; index < samples.Length; index++)
        {
            var due = schedule.DueTicks(index, Stopwatch.Frequency);
            samples[index] = new PlacementLoad.Sample(due, due, due + 1, PlacementLoad.Outcome.Success);
        }

        string[] modes = ["pinned", "observe", "automatic"];
        for (var groups = 1; groups <= 2; groups++)
            foreach (var mode in modes)
            {
                var directory = Path.Join(root, groups.ToString(CultureInfo.InvariantCulture), mode);
                await PlacementLoadReport.SaveAsync(directory, schedule, samples, token);
                await File.WriteAllBytesAsync(Path.Join(directory, "manifest.json"), manifest, token);
                var run = new PlacementSweep(JsonNode.Parse(manifest)!.AsObject(), mode, groups, directory);
                await SnapshotAsync(directory, mode, groups, "before", 5, token);
                var revision = string.Equals(mode, "automatic", StringComparison.Ordinal) ? 6 : 5;
                await SnapshotAsync(directory, mode, groups, "after", revision, token);
                await PlacementComparison.CompleteAsync(run, machine, token);
            }

        var rows = await PlacementComparison.VerifyAsync(root, manifest, machine, token);
        _ = await Assert.That(rows.Count).IsEqualTo(6);
        foreach (var row in rows)
            _ = await Assert.That(row!["withinBudget"]!.GetValue<bool>()).IsTrue();

        await CheckReplacementAsync(root, manifest, machine, schedule, samples, token);
        await CheckVotersAsync(root, manifest, machine, token);
        var other = new JsonObject { ["revision"] = new string('a', 40), ["cpu"] = "other" };
        _ = await Assert.That(PlacementComparison.VerifyAsync(root, manifest, other, token)).Throws<InvalidDataException>();
        var cell = Path.Join(root, "1", "pinned");
        var path = Path.Join(cell, "manifest.json");
        byte[] altered = [.. manifest, 32];
        await File.WriteAllBytesAsync(path, altered, token);
        _ = await Assert.That(PlacementComparison.VerifyAsync(root, manifest, machine, token)).Throws<InvalidDataException>();
        await File.WriteAllBytesAsync(path, manifest, token);
        await SnapshotAsync(cell, "pinned", 1, "after", 6, token);
        _ = await Assert.That(PlacementComparison.VerifyAsync(root, manifest, machine, token)).Throws<InvalidDataException>();
        await SnapshotAsync(cell, "pinned", 1, "after", 5, token);
        await SnapshotAsync(Path.Join(root, "1", "observe"), "observe", 1, "after", 6, token);
        _ = await Assert.That(PlacementComparison.VerifyAsync(root, manifest, machine, token)).Throws<InvalidDataException>();
    }

    /// <summary>Both thresholds are inclusive and a single out-of-budget dimension fails.</summary>
    [Test]
    public async Task RequiresBothLatencyAndGoodput()
    {
        _ = await Assert.That(PlacementComparison.WithinBudget(100, 12000, 110, 11400)).IsTrue();
        _ = await Assert.That(PlacementComparison.WithinBudget(100, 12000, 110.01, 12000)).IsFalse();
        _ = await Assert.That(PlacementComparison.WithinBudget(100, 12000, 90, 11399)).IsFalse();
    }

    private static async Task CheckReplacementAsync(
        string root,
        byte[] manifest,
        JsonObject machine,
        PlacementSchedule schedule,
        PlacementLoad.Sample[] samples,
        CancellationToken token)
    {
        var first = Path.Join(root, "1", "automatic");
        samples[0] = new PlacementLoad.Sample(0, 0, 2, PlacementLoad.Outcome.Success);
        await PlacementLoadReport.SaveAsync(first, schedule, samples, token);
        _ = await PlacementLoadReport.VerifyAsync(first, schedule, token);
        _ = await Assert.That(PlacementComparison.VerifyAsync(root, manifest, machine, token)).Throws<InvalidDataException>();
        samples[0] = new PlacementLoad.Sample(0, 0, 1, PlacementLoad.Outcome.Success);
        await PlacementLoadReport.SaveAsync(first, schedule, samples, token);
        _ = await PlacementComparison.VerifyAsync(root, manifest, machine, token);
    }

    private static async Task CheckVotersAsync(string root, byte[] manifest, JsonObject machine, CancellationToken token)
    {
        var directory = Path.Join(root, "1", "automatic");
        var run = new PlacementSweep(JsonNode.Parse(manifest)!.AsObject(), "automatic", 1, directory);
        var file = Path.Join(directory, "after.json");
        var snapshot = JsonNode.Parse(await File.ReadAllTextAsync(file, token))!;
        snapshot["voters"]!["0"]![2] = "n1";
        await File.WriteAllTextAsync(file, snapshot.ToJsonString(), token);
        await PlacementComparison.CompleteAsync(run, machine, token);
        _ = await Assert.That(PlacementComparison.VerifyAsync(root, manifest, machine, token)).Throws<InvalidDataException>();
        await SnapshotAsync(directory, "automatic", 1, "after", 6, token);
        await PlacementComparison.CompleteAsync(run, machine, token);
        _ = await PlacementComparison.VerifyAsync(root, manifest, machine, token);
    }

    private static byte[] Manifest()
    {
        var input = new JsonObject
        {
            ["revision"] = new string('a', 40),
            ["groupCounts"] = new JsonArray(1, 2),
            ["replicas"] = 3,
            ["requestsPerSecond"] = 100,
            ["workers"] = 4,
            ["payloadBytes"] = 256,
            ["workload"] = "uniform",
            ["foreground"] = new JsonObject { ["ControlRequestsPerSecond"] = 100 },
        };
        return Encoding.UTF8.GetBytes(input.ToJsonString());
    }

    private static async Task SnapshotAsync(string directory, string mode, int groups, string phase, int revision, CancellationToken token)
    {
        var processes = new JsonArray();
        for (var i = 0; i < 3; i++)
        {
            JsonNode host = new JsonObject
            {
                ["pid"] = i + 1,
                ["cpuTicks"] = string.Equals(phase, "before", StringComparison.Ordinal) ? 10 : 20,
                ["workingSetBytes"] = 4096,
            };
            processes.Add(host);
            var metric = string.Create(CultureInfo.InvariantCulture, $"{phase}-{i}.prom");
            await File.WriteAllTextAsync(Path.Join(directory, metric), "requests 1\n", token);
        }

        var voters = new JsonObject();
        for (var i = 0; i < groups; i++)
            voters[i.ToString(CultureInfo.InvariantCulture)] = new JsonArray("n1", "n2", "n3");

        var snapshot = new JsonObject
        {
            ["mode"] = mode,
            ["initialGroups"] = groups,
            ["groups"] = groups,
            ["owners"] = groups,
            ["voters"] = voters,
            ["mapRevision"] = revision,
            ["processes"] = processes,
        };
        await File.WriteAllTextAsync(Path.Join(directory, phase + ".json"), snapshot.ToJsonString(), token);
    }
}
