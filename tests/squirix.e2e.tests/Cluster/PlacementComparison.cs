using System;
using System.Buffers;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Security.Cryptography;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;

namespace Squirix.E2ETests.Cluster;

/// <summary>Compares each policy with its own fixed-group control at the same offered load.</summary>
internal static class PlacementComparison
{
    private static readonly SearchValues<char> Hex = SearchValues.Create("0123456789abcdef");

    internal static async Task CompleteAsync(PlacementSweep run, JsonObject environment, CancellationToken token)
    {
        var marker = await MarkerAsync(run, environment, token);
        await File.WriteAllTextAsync(Path.Join(run.Results, "verified.json"), marker.ToJsonString(), token);
    }

    internal static SortedSet<int> Counts(JsonObject input)
    {
        var counts = new SortedSet<int>();
        foreach (var item in input["groupCounts"]!.AsArray())
        {
            var count = item!.GetValue<int>();
            if (count is < 1 or > 64 || !counts.Add(count))
                throw new InvalidDataException("Invalid or repeated group count.");
        }

        return counts.Count >= 2 ? counts : throw new InvalidDataException("A sweep requires multiple group counts.");
    }

    internal static async Task<JsonArray> VerifyAsync(string root, byte[] manifest, JsonObject environment, CancellationToken token)
    {
        var input = Parse(manifest);
        var revision = input["revision"]!.GetValue<string>();
        if (revision.Length != 40 || revision.AsSpan().ContainsAnyExcept(Hex) || !string.Equals(revision, environment["revision"]!.GetValue<string>(), StringComparison.Ordinal))
            throw new InvalidDataException("Invalid placement revision.");

        var rows = new JsonArray();
        string[] policies = ["pinned", "observe", "automatic"];
        foreach (var count in Counts(input))
        {
            var reference = 0.0;
            var successes = 0;
            foreach (var mode in policies)
            {
                var directory = Path.Join(root, count.ToString(CultureInfo.InvariantCulture), mode);
                var run = new PlacementSweep(input, mode, count, directory);
                var actual = await File.ReadAllBytesAsync(Path.Join(directory, "manifest.json"), token);
                if (!actual.AsSpan().SequenceEqual(manifest))
                    throw new InvalidDataException($"Mismatched placement inputs or environment in {directory}.");

                var before = await ReadAsync(directory, "before.json", token);
                var after = await ReadAsync(directory, "after.json", token);
                CheckGeometry(run, before, after);
                var report = await PlacementLoadReport.VerifyAsync(directory, run.Schedule, token);
                var marker = await MarkerAsync(run, environment, token);
                if (!JsonNode.DeepEquals(marker, await ReadAsync(directory, "verified.json", token)))
                    throw new InvalidDataException($"Inconsistent completion record for {directory}.");

                var window = report["measurement"]!;
                var latency = window["p99Milliseconds"]!.GetValue<double>();
                var completed = window["succeededInWindow"]!.GetValue<int>();
                if (string.Equals(mode, "pinned", StringComparison.Ordinal))
                {
                    reference = latency;
                    successes = completed;
                }

                JsonNode row = new JsonObject
                {
                    ["mode"] = mode,
                    ["initialGroups"] = count,
                    ["finalGroups"] = after["groups"]!.GetValue<int>(),
                    ["measurement"] = window.DeepClone(),
                    ["withinBudget"] = WithinBudget(reference, successes, latency, completed),
                };
                rows.Add(row);
            }
        }

        return rows;
    }

    internal static bool WithinBudget(double referenceP99, int referenceCount, double p99, int count) => double.IsFinite(referenceP99) && referenceP99 >= 0 && p99 >= 0 &&
                                                                                                         p99 <= referenceP99 * 1.10 && referenceCount > 0 &&
                                                                                                         count * 100L >= referenceCount * 95L;

    private static void CheckGeometry(PlacementSweep run, JsonObject before, JsonObject after)
    {
        var fixedMap = !string.Equals(run.Mode, "automatic", StringComparison.Ordinal);
        var start = before["mapRevision"]!.GetValue<ulong>();
        var end = after["mapRevision"]!.GetValue<ulong>();
        if (before["groups"]!.GetValue<int>() != run.Groups || before["owners"]!.GetValue<int>() != run.Groups || end < start || (fixedMap && end != start) ||
            (end == start && (after["groups"]!.GetValue<int>() != run.Groups || after["owners"]!.GetValue<int>() != run.Groups)))
            throw new InvalidDataException("Unexpected placement geometry or map revision.");

        CheckVoters(before, run.Replicas);
        CheckVoters(after, run.Replicas);
        CheckProcesses(run, before, "before");
        CheckProcesses(run, after, "after");
        for (var i = 0; i < run.Replicas; i++)
        {
            var first = before["processes"]![i]!;
            var last = after["processes"]![i]!;
            if (first["pid"]!.GetValue<int>() != last["pid"]!.GetValue<int>() || first["cpuTicks"]!.GetValue<long>() > last["cpuTicks"]!.GetValue<long>())
                throw new InvalidDataException("Placement process restarted or its CPU counter regressed.");
        }
    }

    private static void CheckProcesses(PlacementSweep run, JsonObject report, string phase)
    {
        var processes = report["processes"]!.AsArray();
        if (!string.Equals(report["mode"]!.GetValue<string>(), run.Mode, StringComparison.Ordinal) || report["initialGroups"]!.GetValue<int>() != run.Groups ||
            processes.Count != run.Replicas)
            throw new InvalidDataException("Mismatched placement mode, group count or replica count.");

        var seen = new HashSet<int>();
        for (var i = 0; i < processes.Count; i++)
        {
            var item = processes[i]!;
            var pid = item["pid"]!.GetValue<int>();
            var metrics = Path.Join(run.Results, string.Create(CultureInfo.InvariantCulture, $"{phase}-{i}.prom"));
            if (pid <= 0 || !seen.Add(pid) || item["cpuTicks"]!.GetValue<long>() < 0 || item["workingSetBytes"]!.GetValue<long>() <= 0 || new FileInfo(metrics).Length == 0)
                throw new InvalidDataException("Missing or inconsistent process metrics.");
        }
    }

    private static void CheckVoters(JsonObject snapshot, int replicas)
    {
        var groups = snapshot["groups"]!.GetValue<int>();
        var owners = snapshot["owners"]!.GetValue<int>();
        var voters = snapshot["voters"]!.AsObject();
        if (owners <= 0 || owners > groups || voters.Count != groups)
            throw new InvalidDataException("Missing placement owner or group.");

        foreach (var group in voters)
        {
            var distinct = new HashSet<string>(StringComparer.Ordinal);
            foreach (var member in group.Value!.AsArray())
            {
                var id = member!.GetValue<string>();
                if (string.IsNullOrWhiteSpace(id) || !distinct.Add(id))
                    throw new InvalidDataException("Missing or repeated voter.");
            }

            if (distinct.Count != replicas)
                throw new InvalidDataException("Placement changed the replication factor.");
        }
    }

    private static async Task<string> DigestAsync(string path, CancellationToken token)
    {
        await using Stream file = File.OpenRead(path);
        return Convert.ToHexString(await SHA256.HashDataAsync(file, token));
    }

    private static async Task<JsonObject> MarkerAsync(PlacementSweep run, JsonObject environment, CancellationToken token)
    {
        var files = new JsonObject();
        foreach (var name in new[] { "manifest.json", "placement-load.json", "before.json", "after.json" })
            files[name] = await DigestAsync(Path.Join(run.Results, name), token);

        for (var i = 0; i < run.Replicas; i++)
        {
            var suffix = i.ToString(CultureInfo.InvariantCulture) + ".prom";
            files["before-" + suffix] = await DigestAsync(Path.Join(run.Results, "before-" + suffix), token);
            files["after-" + suffix] = await DigestAsync(Path.Join(run.Results, "after-" + suffix), token);
        }

        return new JsonObject
        {
            ["mode"] = run.Mode,
            ["groups"] = run.Groups,
            ["environment"] = environment.DeepClone(),
            ["files"] = files,
        };
    }

    private static JsonObject Parse(byte[] bytes) => JsonNode.Parse(bytes, documentOptions: new JsonDocumentOptions { AllowDuplicateProperties = false })!.AsObject();

    private static async Task<JsonObject> ReadAsync(string directory, string file, CancellationToken token) =>
        Parse(await File.ReadAllBytesAsync(Path.Join(directory, file), token));
}
