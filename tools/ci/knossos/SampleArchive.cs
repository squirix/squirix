using System;
using System.IO;
using System.Text.Json.Nodes;
using System.Threading.Tasks;
using static Squirix.Tools.Evidence;
using static Squirix.Tools.SampleHistory;

namespace Squirix.Tools;

/// <summary>Builds complete RF3 and RF5 archives for replay controls.</summary>
internal static class SampleArchive
{
    internal const string RevisionId = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

    internal static async Task CreateAsync(string root, int rf)
    {
        await ProcessAsync(Path.Join(root, "run"), "chaos", rf, 1).ConfigureAwait(false);
        await ProcessAsync(Path.Join(root, "leader-exit"), "leader-exit", rf, 2).ConfigureAwait(false);
        await ProcessAsync(Path.Join(root, "dns-loss"), "leader-dns-loss", rf, 3).ConfigureAwait(false);
        if (rf == 3)
        {
            var folder = Directory.CreateDirectory(Path.Join(root, "dynamic-handoff")).FullName;
            var meta = new JsonObject { ["tested"] = RevisionId, ["runtime"] = "linux", ["workload"] = "dynamic-correctness-rf3-rf5" };
            await WriteAsync(Path.Join(folder, "revision.json"), meta).ConfigureAwait(false);
            await HandoffAsync(folder, 3).ConfigureAwait(false);
            await HandoffAsync(folder, 5).ConfigureAwait(false);
        }
    }

    private static async Task ProcessAsync(string root, string scenario, int rf, int identity)
    {
        var dir = Directory.CreateDirectory(Path.Join(root, "control")).FullName;
        var events = new JsonArray(new JsonObject { ["event"] = "founders-ready" });
        var effects = new JsonArray();
        var schedule = new JsonArray();
        var groups = new JsonObject();
        var plan = ChaosSchedule.Build(1478, rf, scenario);
        for (var i = 0; i < plan.Count; i++)
        {
            var (kind, nodes) = plan[i];
            Push(schedule, new JsonObject { ["kind"] = kind, ["nodes"] = Numbers(nodes) });
            var key = $"step-{i}-0:{{key}}";
            var window = new JsonObject { ["active"] = 4 * rf, ["closing"] = (4 * rf) + 4 };
            if (Same(kind, "partition"))
            {
                var refusals = new JsonArray();
                for (var j = 0; j < rf / 2; j++)
                    Push(refusals, new JsonArray("Unavailable", "FailedPrecondition"));

                window["partition"] = new JsonObject
                {
                    ["Key"] = key,
                    ["Majority"] = nodes[^1],
                    ["Minority"] = Numbers(nodes[..(rf / 2)]),
                    ["Refusals"] = refusals,
                    ["Written"] = 1,
                    ["Retained"] = 1,
                };
                var recovery = new JsonObject { ["partitionKey"] = key, ["readback"] = Numbers(Array.ConvertAll(nodes, static _ => 1)) };
                await WriteAsync(Path.Join(dir, "partition-recovery.json"), recovery).ConfigureAwait(false);
            }

            foreach (var phase in new[] { "fault-start", "fault-active", "fault-window", "healed" })
            {
                var row = new JsonObject { ["event"] = phase, ["kind"] = kind, ["nodes"] = Numbers(nodes) };
                if (ChaosSchedule.IsExit(kind) || Same(kind, "pause"))
                {
                    row["leader_before"] = new JsonObject { ["node"] = 1 };
                    var ordered = new JsonArray(1);
                    foreach (var node in nodes)
                    {
                        if (node != 1)
                            ordered.Add((JsonNode)node);
                    }

                    row["nodes"] = ordered;
                }

                if (Same(phase, "fault-window"))
                    row["window"] = window;

                Push(events, row);
            }

            await StepAsync(dir, rf, i, identity, groups, effects).ConfigureAwait(false);
        }

        foreach (var phase in new[] { "register-writers-stopped", "all-nodes-stopped", "register-checkpoint-captured", "full-cluster-restart", "register-readback-complete", "recovered-nodes-stopped", "register-effects-captured", "audit-restart", "passed" })
            Push(events, new JsonObject { ["event"] = phase });

        var mapping = new JsonObject { ["groups"] = groups, ["probe"] = $"step-{plan.Count + 1}-0:probe" };
        await WriteAsync(Path.Join(dir, "register-groups.json"), mapping).ConfigureAwait(false);
        await WriteAsync(Path.Join(dir, "register-effects.json"), effects).ConfigureAwait(false);
        effects.RemoveAt(effects.Count - 1);
        await WriteAsync(Path.Join(dir, "register-checkpoint.json"), effects).ConfigureAwait(false);
        var run = new JsonObject
        {
            ["seed"] = 1478,
            ["cluster_id"] = Guid.Parse($"{identity:x32}").ToString("D"),
            ["commit"] = RevisionId,
            ["replicas"] = rf,
            ["manifest_version"] = 2,
            ["initial_groups"] = rf,
            ["scenario"] = scenario,
            ["schedule"] = schedule,
            ["events"] = events,
        };
        await WriteAsync(Path.Join(root, "run.json"), run).ConfigureAwait(false);
    }

    private static JsonArray Numbers(int[] nodes) => [.. Array.ConvertAll(nodes, static n => (JsonNode)n)];

    private static async Task StepAsync(string dir, int rf, int step, int identity, JsonObject groups, JsonArray effects)
    {
        var keys = new string[rf];
        for (var i = 0; i < rf; i++)
        {
            keys[i] = $"step-{step}-{i}:{{key}}";
            groups[keys[i]] = $"group-{i}";
        }

        var history = new SampleHistory((10 * identity) + step, "process-chaos", keys);
        foreach (var key in keys)
        {
            history.Add(key, 1, true);
            history.Add(key, 10);
        }

        history.Add(keys[0], 1, true, 3);
        history.Add(keys[0], 11, true, 2);
        history.Overlap();
        await WriteAsync(Path.Join(dir, $"{step}.recovered"), history.Count).ConfigureAwait(false);
        history.Add(keys[0], 11, true, 4);
        foreach (var key in keys)
            history.Add(key, 1, true, Same(key, keys[0]) ? 5 : 2);
        for (var i = 0; i < rf; i++)
            foreach (var key in keys)
                history.Add(key, i + 2, false, Same(key, keys[0]) ? 5 : 2);
        await history.SaveAsync(Path.Join(dir, $"{step}.history.json"), effects, step: step).ConfigureAwait(false);
    }

    private static async Task HandoffAsync(string folder, int rf)
    {
        var prefix = Path.Join(folder, $"{rf}-replicas-handoff");
        var restart = JsonNode.Parse("""{"seedless":true,"movingGroup":"target","movingEpoch":2,"stoppingAt":8,"stoppedAt":8,"startingAt":9,"startedAt":9,"verifiedAt":20}""")!;
        restart["startedNodes"] = rf + 1;
        var fault = JsonNode.Parse("""{"movingKey":"moving","stationaryKey":"stationary","targetGroup":"target","targetEpoch":2}""")!;
        await WriteAsync(prefix + ".restart.json", restart).ConfigureAwait(false);
        await WriteAsync(prefix + ".fault.json", fault).ConfigureAwait(false);
        string[] keys = ["moving", "stationary"];
        var history = new SampleHistory(rf, "dynamic-history", keys);
        foreach (var key in keys)
        {
            history.Add(key, 1, true);
            history.Add(key, 2);
        }

        await history.SaveAsync(prefix + ".before-restart.history.json", [], prefix: true).ConfigureAwait(false);
        foreach (var key in keys)
        {
            history.Add(key, 2);
            history.Add(key, 1, true, 2);
            history.Add(key, 2, false, 2);
        }

        var effects = new JsonArray();
        await history.SaveAsync(prefix + ".history.json", effects).ConfigureAwait(false);
        await WriteAsync(prefix + ".effects.json", effects).ConfigureAwait(false);
    }
}
