using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Numerics;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using static Squirix.Tools.Evidence;
using static Squirix.Tools.ObserverOrder;
using static Squirix.Tools.Replay;

namespace Squirix.Tools;

/// <summary>Validates recorded operations before offline replay.</summary>
internal static partial class Campaign
{
    private static readonly string[] Tables = ["writes", "reads", "failedReadCalls"];
    private static readonly string[] Phases = ["fault-start", "fault-active", "fault-window", "healed"];
    private static readonly string[] Milestones =
    [
        "register-writers-stopped", "all-nodes-stopped", "register-checkpoint-captured", "full-cluster-restart",
        "register-readback-complete", "recovered-nodes-stopped", "register-effects-captured", "audit-restart", "passed",
    ];

    internal static JsonElement[] Schedule(JsonElement run, int rf, string revision, string scenario, BigInteger seed)
    {
        Require(
            Same(run.Text("commit"), revision) && Same(run.Text("scenario"), scenario) && run.Number("replicas") == rf &&
                run.Number("manifest_version") == 2 && run.Number("initial_groups") == rf &&
                BigInteger.Parse(run.GetProperty("seed").GetRawText(), CultureInfo.InvariantCulture) == seed,
            "Wrong run identity");
        var plan = run.Rows("schedule");
        var expected = ChaosSchedule.Build(seed, rf, scenario);
        Require(plan.Length == expected.Count, "Incomplete fault plan");
        var events = run.Rows("events");
        var observed = new List<JsonElement>(events.Length);
        foreach (var item in events)
        {
            var name = item.Text("event");
            Require(!Same(name, "failed"), "Failed campaign");
            if (Same(name, "founders-ready") || Array.IndexOf(Phases, name) >= 0 || Array.IndexOf(Milestones, name) >= 0)
                observed.Add(item);
        }

        var end = 1 + (plan.Length * Phases.Length);
        Require(observed.Count == end + Milestones.Length && Same(observed[0].Text("event"), "founders-ready") && Same(events[^1].Text("event"), "passed"), "Missing events");
        for (var i = 0; i < Milestones.Length; i++)
            Require(Same(observed[end + i].Text("event"), Milestones[i]), Milestones[i]);

        var windows = new JsonElement[plan.Length];
        for (var i = 0; i < plan.Length; i++)
        {
            var (kind, nodes) = expected[i];
            Require(Same(plan[i].Text("kind"), kind) && plan[i].GetPropertyCount() == 2 && Nodes(plan[i], "nodes").AsSpan().SequenceEqual(nodes), "Seed mismatch");
            var first = 1 + (i * Phases.Length);
            for (var p = 0; p < Phases.Length; p++)
            {
                var item = observed[first + p];
                var target = nodes;
                if (ChaosSchedule.IsExit(kind) || Same(kind, "pause"))
                {
                    var leader = item.GetProperty("leader_before").GetProperty("node").GetInt32();
                    Require(Array.IndexOf(nodes, leader) >= 0, "Invalid leader");
                    target = new int[nodes.Length];
                    target[0] = leader;
                    var next = 1;
                    foreach (var node in nodes)
                    {
                        if (node != leader)
                            target[next++] = node;
                    }
                }

                Require(
                    Same(item.Text("event"), Phases[p]) && Same(item.Text("kind"), kind) && Nodes(item, "nodes").AsSpan().SequenceEqual(target) &&
                        JsonElement.DeepEquals(item.GetProperty("nodes"), observed[first].GetProperty("nodes")),
                    "Observed fault differs from plan");
            }

            windows[i] = observed[first + 2].GetProperty("window");
        }

        return windows;
    }

    internal static int[] Nodes(JsonElement item, string field) => Array.ConvertAll(item.Rows(field), static node => node.GetInt32());

    internal static void Contenders(JsonElement[] writes, string target, long recovered)
    {
        var latest = new Dictionary<string, long>(StringComparer.Ordinal);
        var acknowledged = new HashSet<string>(StringComparer.Ordinal);
        var values = new HashSet<long>();
        var overlap = false;
        var rows = new List<JsonElement>();
        foreach (var write in writes)
        {
            if (Same(write[0].GetString(), target))
                rows.Add(write);
        }

        rows.Sort(static (a, b) => Invoke(a).CompareTo(Invoke(b)));
        foreach (var row in System.Runtime.InteropServices.CollectionsMarshal.AsSpan(rows))
        {
            var client = Stamp(row)[0].GetString()!;
            Require(values.Add(row[1].GetInt64()) && latest.GetValueOrDefault(client) < Invoke(row), "Duplicate value or overlapping calls by one writer");
            foreach (var end in latest.Values)
                overlap |= end > Invoke(row);

            latest[client] = Response(row);
            if (row[4].GetBoolean() && Invoke(row) > recovered)
                _ = acknowledged.Add(client);
        }

        Require(overlap && latest.Count == 2 && acknowledged.SetEquals(latest.Keys), "Missing competing writers or recovery");
    }

    internal static void Window(JsonElement history, string[] keys, JsonElement window, long recovered)
    {
        var active = window.Number("active");
        var closing = window.Number("closing");
        Require(active > 0 && active <= closing && closing <= recovered && recovered < history.Number("eventCount"), "Invalid fault window");
        var during = false;
        foreach (var table in Tables)
            foreach (var row in history.Rows(table))
                during |= Same(row[0].GetString(), keys[0]) && Invoke(row) <= closing && Response(row) > active;

        Require(during, "No target operation during fault");
        var writes = history.Rows("writes");
        var confirmed = new HashSet<string>(StringComparer.Ordinal);
        long last = 0;
        foreach (var row in writes)
        {
            last = Math.Max(last, Response(row));
            if (row[4].GetBoolean() && Invoke(row) > recovered)
                _ = confirmed.Add(row[0].GetString()!);
        }

        Require(confirmed.SetEquals(keys), "Missing recovery writes");
        Contenders(writes, keys[0], recovered);
        var reads = history.Rows("reads");
        var split = reads.Length - (keys.Length * keys.Length);
        Require(split > 0, "Missing readback");
        var readers = new HashSet<string>(StringComparer.Ordinal);
        for (var i = split; i < reads.Length; i += keys.Length)
        {
            var reader = Stamp(reads[i])[0].GetString()!;
            Require(readers.Add(reader), "Repeated recovery reader");
            for (var j = 0; j < keys.Length; j++)
            {
                var row = reads[i + j];
                Require(Same(row[0].GetString(), keys[j]) && Invoke(row) > last && Same(Stamp(row)[0].GetString(), reader), "Incomplete recovery reads");
            }
        }

        for (var i = 0; i < split; i++)
            Require(!readers.Contains(Stamp(reads[i])[0].GetString()!), "Recovery reader not fresh");
    }

    internal static async Task PartitionAsync(string folder, JsonElement step, JsonElement window, string key)
    {
        if (!Same(step.Text("kind"), "partition"))
        {
            Require(!window.TryGetProperty("partition", out var item) || item.ValueKind == JsonValueKind.Null, "Unexpected partition");
            return;
        }

        var evidence = window.GetProperty("partition");
        var nodes = Nodes(step, "nodes");
        var minority = nodes.Length / 2;
        Require(
            Same(evidence.Text("Key"), key) && evidence.Number("Majority") == nodes[^1] && Nodes(evidence, "Minority").AsSpan().SequenceEqual(nodes.AsSpan(0, minority)) &&
                evidence.Number("Written") == 1 && evidence.Number("Retained") == 1,
            "Partition probe mismatch");
        var recovery = await LoadAsync(Path.Join(folder, "partition-recovery.json")).ConfigureAwait(false);
        var reads = Nodes(recovery, "readback");
        Require(Same(recovery.Text("partitionKey"), key) && reads.Length == nodes.Length && Array.TrueForAll(reads, static n => n == 1), "Majority readback missing");
        var refusals = evidence.Rows("Refusals");
        Require(refusals.Length == minority, "Missing minority refusals");
        foreach (var pair in refusals)
        {
            Require(pair.GetArrayLength() == 2, "Missing refusal pair");
            foreach (var status in pair.EnumerateArray())
                Require(Same(status.GetString(), "Unavailable") || Same(status.GetString(), "FailedPrecondition"), "Missing minority refusal");
        }
    }

    internal static void Checkpoint(JsonElement[] checkpoint, JsonElement[] effects)
    {
        var limits = new Dictionary<string, long>(StringComparer.Ordinal);
        foreach (var row in checkpoint)
        {
            var group = row.Text("Group");
            limits[group] = Math.Max(limits.GetValueOrDefault(group), row.Number("Index"));
        }

        var prefix = new List<JsonElement>(checkpoint.Length);
        foreach (var row in effects)
        {
            if (row.Number("Index") <= limits.GetValueOrDefault(row.Text("Group")))
                prefix.Add(row);
        }

        Require(checkpoint.Length > 0 && prefix.Count == checkpoint.Length, "Incomplete checkpoint");
        Array.Sort(checkpoint, ComparePosition);
        prefix.Sort(ComparePosition);
        for (var i = 0; i < prefix.Count; i++)
            Require(JsonElement.DeepEquals(checkpoint[i], prefix[i]), "Changed checkpoint");
    }

    internal static int ComparePosition(JsonElement a, JsonElement b)
    {
        var group = string.CompareOrdinal(a.Text("Group"), b.Text("Group"));
        return group != 0 ? group : a.Number("Index").CompareTo(b.Number("Index"));
    }

    internal static async Task ProcessAsync(string folder, string name, JsonElement run, JsonElement[] windows, int rf, List<Input> inputs)
    {
        var manifest = await LoadAsync(Path.Join(folder, "register-groups.json")).ConfigureAwait(false);
        var groups = manifest.GetProperty("groups");
        var effects = await LoadAsync(Path.Join(folder, "register-effects.json")).ConfigureAwait(false);
        var checkpoint = await LoadAsync(Path.Join(folder, "register-checkpoint.json")).ConfigureAwait(false);
        Checkpoint([.. checkpoint.EnumerateArray()], [.. effects.EnumerateArray()]);
        var steps = run.Rows("schedule");
        Require(Directory.GetFiles(folder, "*.history.json", SearchOption.AllDirectories).Length == steps.Length, "Unexpected histories");
        var writes = new List<JsonElement>(steps.Length);
        var records = new List<JsonElement>(steps.Length);
        var declared = new HashSet<string>(StringComparer.Ordinal);
        var owners = new HashSet<string>(StringComparer.Ordinal);
        var histories = new JsonElement[steps.Length];
        for (var i = 0; i < steps.Length; i++)
        {
            var path = Path.Join(folder, $"{i}.history.json");
            var bytes = await File.ReadAllBytesAsync(path, CancellationToken.None).ConfigureAwait(false);
            var history = Parse(bytes);
            histories[i] = history;
            writes.AddRange(history.Rows("writes"));
            records.AddRange(await AttemptsAsync(path, history).ConfigureAwait(false));
            var keys = Array.ConvertAll(history.Rows("keys"), static k => k.GetString()!);
            Require(Same(history.Text("namespace"), "process-chaos") && keys.Length == rf, "Wrong register set");
            for (var j = 0; j < keys.Length; j++)
            {
                Require(keys[j].StartsWith($"step-{i}-{j}:", StringComparison.Ordinal) && declared.Add(keys[j]), "Wrong step key");
                _ = owners.Add(groups.Text(keys[j]));
            }

            await PartitionAsync(folder, steps[i], windows[i], keys[0]).ConfigureAwait(false);
            var recovered = await LoadAsync(Path.Join(folder, $"{i}.recovered")).ConfigureAwait(false);
            Window(history, keys, windows[i], recovered.GetInt64());
            inputs.Add(new Input($"{name}-{i}.history.json", bytes));
        }

        Require(groups.GetPropertyCount() == declared.Count && owners.Count == rf, "Wrong group map");
        JsonElement[] committed = [.. effects.EnumerateArray()];
        if (Same(name, "dns-loss"))
        {
            var probe = manifest.Text("probe");
            Require(probe.StartsWith($"step-{steps.Length + 1}-0:", StringComparison.Ordinal) && !declared.Contains(probe), "Wrong DNS probe");
            var count = 0;
            foreach (var row in committed)
            {
                if (!Same(row.Text("Key"), probe))
                    committed[count++] = row;
            }

            Array.Resize(ref committed, count);
        }

        var indexes = Effects([.. writes], [.. records], committed, groups);
        foreach (var history in histories)
            CommittedOrder(history, indexes);
    }
}
