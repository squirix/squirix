using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Security.Cryptography;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using static Squirix.Tools.Evidence;
using static Squirix.Tools.SampleHistory;

namespace Squirix.Tools;

/// <summary>Mutates one item of evidence at a time in a known-good campaign.</summary>
internal static class ArchiveChecks
{
    internal static async Task VerifyAsync(string folder, int rf)
    {
        var root = Path.Join(folder, $"rf{rf}");
        var plan = ChaosSchedule.Build(1478, rf, "chaos");
        string[] kinds = ["bridge", "clock", "partition", "kill", "graceful-stop", "latency", "one-way", "disk-full", "pause"];
        Require(plan.Count == kinds.Length, "Wrong plan length");
        for (var i = 0; i < kinds.Length; i++)
            Require(Same(plan[i].Kind, kinds[i]), kinds[i]);

        int[] first = rf == 3 ? [2, 0, 1] : [3, 2, 1, 4, 0];
        int[] second = rf == 3 ? [1, 0, 2] : [2, 3, 4, 1, 0];
        Require(plan[3].Nodes.AsSpan().SequenceEqual(first) && plan[4].Nodes.AsSpan().SequenceEqual(second), "Seed mismatch");
        await SampleArchive.CreateAsync(root, rf).ConfigureAwait(false);
        string[] args = ["batch", "--root", root, "--replicas", rf.ToString(CultureInfo.InvariantCulture), "--revision", SampleArchive.RevisionId, "--seed", "1478", "--classpath-file", Path.Join(root, "missing")];
        var inputs = new List<Replay.Input>();
        await Replay.CollectAsync(args, root, inputs, []).ConfigureAwait(false);
        await ManifestAsync(folder, root, args, inputs, rf).ConfigureAwait(false);
        if (rf == 5)
            await RejectAsync(() => Replay.CollectAsync([.. args[..8], "1285140768"], root, [], [])).ConfigureAwait(false);

        Task CollectAsync()
        {
            return Replay.CollectAsync(args, root, [], []);
        }

        var count = 0;
        foreach (var (name, change) in Changes(rf))
        {
            var path = Path.Join(root, name);
            await MutateAsync(path, change, CollectAsync).ConfigureAwait(false);
            count++;
        }

        Console.WriteLine($"RF{rf} rejected {count} corruptions");
        var history = Path.Join(root, "run/control/0.history.json");
        var extra = Path.Join(root, "run/control/9.history.json");
        File.Copy(history, extra);
        await RejectAsync(CollectAsync).ConfigureAwait(false);
        File.Delete(extra);
        File.Delete(history);
        await RejectAsync(CollectAsync).ConfigureAwait(false);
    }

    internal static async Task MutateAsync(string path, Action<JsonNode> change, Func<Task> check)
    {
        var bytes = await File.ReadAllBytesAsync(path, CancellationToken.None).ConfigureAwait(false);
        var copy = JsonNode.Parse(bytes)!;
        change(copy);
        await WriteAsync(path, copy).ConfigureAwait(false);
        await RejectAsync(check).ConfigureAwait(false);
        await File.WriteAllBytesAsync(path, bytes, CancellationToken.None).ConfigureAwait(false);
    }

    internal static async Task RejectAsync(Func<Task> action)
    {
        try
        {
            await action().ConfigureAwait(false);
        }
        catch (Exception failure) when (failure is InvalidDataException or KeyNotFoundException or FileNotFoundException)
        {
            return;
        }

        throw new InvalidDataException("Accepted corrupt evidence");
    }

    private static async Task ManifestAsync(string folder, string root, string[] args, List<Replay.Input> inputs, int rf)
    {
        var archive = Directory.CreateDirectory(Path.Join(root, "knossos"));
        var prior = Path.Join(archive.FullName, "report.json");
        await WriteAsync(prior, new JsonObject { ["verdict"] = "BLOCKED" }).ConfigureAwait(false);
        var original = await File.ReadAllBytesAsync(prior, CancellationToken.None).ConfigureAwait(false);
        var output = Path.Join(folder, $"output-{rf}");
        string[] command = [.. args, "--output", output];
        try
        {
            await Replay.RunAsync(command).ConfigureAwait(false);
            throw new InvalidOperationException("Accepted missing classpath");
        }
        catch (FileNotFoundException failure) when (Same(failure.FileName, args[^1]))
        {
            var report = await LoadAsync(Path.Join(output, "report.json")).ConfigureAwait(false);
            var bytes = await File.ReadAllBytesAsync(Path.Join(output, "cases.json"), CancellationToken.None).ConfigureAwait(false);
            Require(Same(report.Text("verdict"), "BLOCKED") && Same(report.Text("manifestSha256"), Digest(bytes)), "Invalid manifest");
            var cases = Parse(bytes);
            Require(cases.GetArrayLength() == (rf == 3 ? 22 : 20), "Case count");
            await CheckFilesAsync(output, inputs, cases).ConfigureAwait(false);
        }

        await RejectAsync(() => Replay.RunAsync(command)).ConfigureAwait(false);
        var nested = Path.Join(root, "nested");
        await RejectAsync(() => Replay.RunAsync([.. args, "--output", nested])).ConfigureAwait(false);
        var current = await File.ReadAllBytesAsync(prior, CancellationToken.None).ConfigureAwait(false);
        Require(!Directory.Exists(nested) && current.AsSpan().SequenceEqual(original), "Modified archived verdict");
    }

    private static string Digest(byte[] bytes) => Convert.ToHexStringLower(SHA256.HashData(bytes));

    private static async Task CheckFilesAsync(string output, List<Replay.Input> inputs, JsonElement cases)
    {
        var paths = new HashSet<string>(StringComparer.Ordinal);
        var negative = new HashSet<string>(StringComparer.Ordinal);
        var real = new Dictionary<string, byte[]>(StringComparer.Ordinal);
        foreach (var item in System.Runtime.InteropServices.CollectionsMarshal.AsSpan(inputs))
            real.Add(item.Name, item.Bytes);

        foreach (var entry in cases.EnumerateArray())
        {
            var path = entry.Text("path");
            Require(paths.Add(path), path);
            if (!entry.GetProperty("expected").GetBoolean())
                _ = negative.Add(path);

            var data = await File.ReadAllBytesAsync(Path.Join(output, path), CancellationToken.None).ConfigureAwait(false);
            Require(Same(Digest(data), entry.Text("sha256")), path);
            if (path.EndsWith(".history.json", StringComparison.Ordinal))
                Require(real.Remove(path, out var raw) && data.AsSpan().SequenceEqual(raw), path);
        }

        Require(real.Count == 0 && negative.SetEquals(["stale.control.json", "lost.control.json", "refusal-applied.control.json"]), "Lost cases");
    }

    private static IEnumerable<(string File, Action<JsonNode> Change)> Changes(int rf)
    {
        yield return ("run/control/register-checkpoint.json", static r => r[0]!["Term"] = 2);
        yield return ("run/run.json", static r => Pop(r["events"]!, 5));
        if (rf == 5)
        {
            yield return ("leader-exit/control/register-effects.json", static r => Pop(r));
            yield return ("leader-exit/control/register-effects.json", static r => Duplicate(r));
            yield return ("leader-exit/control/register-effects.json", static r => r[0]!["Group"] = "foreign");
            yield return ("leader-exit/control/register-effects.json", static r => r[0]!["Receipt"] = string.Empty);
            yield return ("run/run.json", static r => InconsistentSeed(r));
            yield return ("run/run.json", static r => Partition(r).AsObject().Clear());
            yield return ("run/run.json", static r => Partition(r)["Retained"] = 0);
            yield return ("run/run.json", static r => Pop(Partition(r)["Refusals"]!));
            yield return ("run/run.json", static r => Pop(Partition(r)["Refusals"]![1]!));
            yield return ("run/run.json", static r => Reverse(Partition(r)["Minority"]!));
            yield return ("run/run.json", static r => Partition(r)["Refusals"]![0]![0] = "DeadlineExceeded");
            yield break;
        }

        yield return ("run/run.json", static r => Pop(r["schedule"]!));
        yield return ("run/run.json", static r => r["commit"] = new string('b', 40));
        yield return ("run/run.json", static r => r["manifest_version"] = 1);
        yield return ("run/run.json", static r => r["initial_groups"] = 1);
        yield return ("run/run.json", static r => r["events"]!.AsArray().RemoveAt(0));
        yield return ("run/run.json", static r => Pop(r["events"]!, 3));
        yield return ("run/run.json", static r => r["events"]![1]!["nodes"] = new JsonArray(1, 1, 2));
        yield return ("run/run.json", static r => r["events"]![3]!["window"]!["closing"] = 12);
        yield return ("run/run.json", static r => r["events"]![3]!["window"] = new JsonObject { ["active"] = 4, ["closing"] = 8 });
        yield return ("run/run.json", static r => r["events"]![3]!["window"]!["closing"] = 17);
        yield return ("leader-exit/run.json", static r => Pop(r["events"]!));
        yield return ("dns-loss/run.json", static r => r["scenario"] = "leader-exit");
        yield return ("dns-loss/run.json", static r => r["seed"] = 0);
        yield return ("dns-loss/run.json", static r => r["cluster_id"] = "00000000-0000-0000-0000-000000000001");
        yield return ("run/control/1.history.json", static r => r["writes"]![5]![4] = false);
        yield return ("run/control/1.history.json", static r => r["writes"]![4]![5]![0] = "00000000000000000000000000000001");
        yield return ("run/control/1.history.json", static r => r["writes"]![4]![5]![2] = 16);
        yield return ("run/control/1.history.json", static r => Pop(r["reads"]!));
        yield return ("run/control/partition-recovery.json", static r => Pop(r["readback"]!));
        yield return ("run/control/partition-recovery.json", static r => r["readback"]![1] = 0);
        yield return ("dynamic-handoff/5-replicas-handoff.before-restart.history.json", static r => r["writes"]![0]![1] = 42);
        yield return ("dynamic-handoff/3-replicas-handoff.history.json", static r => Pop(r["reads"]!));
        yield return ("dynamic-handoff/3-replicas-handoff.restart.json", static r => r["startedAt"] = 10);
        yield return ("dynamic-handoff/3-replicas-handoff.restart.json", static r => r["verifiedAt"] = 19);
        yield return ("dynamic-handoff/5-replicas-handoff.restart.json", static r => r["stoppingAt"] = 7);
        yield return ("dynamic-handoff/5-replicas-handoff.restart.json", static r => r["movingEpoch"] = 1);
        yield return ("dynamic-handoff/5-replicas-handoff.restart.json", static r => r["movingGroup"] = "source");
        yield return ("dynamic-handoff/3-replicas-handoff.effects.json", static r => Pop(r));
        yield return ("dynamic-handoff/3-replicas-handoff.effects.json", static r => Duplicate(r));
        yield return ("dynamic-handoff/3-replicas-handoff.effects.json", static r => r[0]!["Term"] = 2);
        yield return ("dynamic-handoff/3-replicas-handoff.effects.json", static r => r[0]!["Value"] = 99);
        yield return ("dynamic-handoff/3-replicas-handoff.effects.json", static r => r[0]!["Receipt"] = "0000000000");
        yield return ("run/control/0.history.json.attempts.json", static r => Pop(r));
        yield return ("run/control/0.history.json.attempts.json", static r => r[0]!["Attempts"]!.AsArray().Clear());
        yield return ("run/control/0.history.json.attempts.json", static r => r[0]!["Value"] = 100);
        yield return ("run/control/0.history.json.attempts.json", static r => r[0]!["Attempts"]![0]!["Number"] = 2);
        yield return ("run/control/0.history.json.attempts.json", static r => r[0]!["Attempts"]![0]!["Operation"] = new string('0', 32));
        yield return ("run/control/0.history.json.attempts.json", static r => Unknown(r));
    }

    private static JsonNode Partition(JsonNode row) => row["events"]![11]!["window"]!["partition"]!;

    private static void Pop(JsonNode array, int index = 1) => array.AsArray().RemoveAt(array.AsArray().Count - index);

    private static void Duplicate(JsonNode rows)
    {
        var copy = rows[0]!.DeepClone();
        copy["Index"] = 100;
        Push(rows.AsArray(), copy);
    }

    private static void Unknown(JsonNode rows)
    {
        var call = rows[0]!["Attempts"]![0]!;
        call["Outcome"] = "info";
        call["Error"] = "Unavailable";
    }

    private static void Reverse(JsonNode array)
    {
        var first = array[0]!.DeepClone();
        array[0] = array.AsArray()[^1]!.DeepClone();
        array.AsArray()[^1] = first;
    }

    private static void InconsistentSeed(JsonNode row)
    {
        var order = row["schedule"]![0]!["nodes"]!;
        Reverse(order);
        for (var i = 1; i <= 4; i++)
            row["events"]![i]!["nodes"] = order.DeepClone();
    }
}
