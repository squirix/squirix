using System;
using System.Globalization;
using System.IO;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;

namespace Squirix.E2ETests.Cluster;

/// <summary>One matrix cell. The exact same manifest is reused for every group count and policy.</summary>
internal sealed class PlacementSweep
{
    private readonly JsonObject _input;

    internal PlacementSweep(JsonObject input, string mode, int groups, string results)
    {
        if (mode is not ("pinned" or "observe" or "automatic"))
            throw new InvalidDataException("Unknown placement mode.");

        _input = input;
        Mode = mode;
        Groups = groups;
        Results = results;
        Replicas = input["replicas"]!.GetValue<int>();
        Workload = input["workload"]!.GetValue<string>();
        PayloadBytes = input["payloadBytes"]!.GetValue<int>();
        var rate = input["requestsPerSecond"]!.GetValue<int>();
        var workers = input["workers"]!.GetValue<int>();
        if (Replicas is not (3 or 5) || groups is < 1 or > 64 || workers is < 1 or > 1024 ||
            rate is < 84 or > 100000 || PayloadBytes is < 1 or > 65536 ||
            Workload is not ("uniform" or "skewed" or "hot" or "tagged" or "large"))
            throw new InvalidDataException("Invalid sweep geometry, rate, or dataset.");

        Schedule = new PlacementSchedule(rate, workers);
    }

    internal string Mode { get; }

    internal int Groups { get; }

    internal int Replicas { get; }

    internal string Workload { get; }

    internal int PayloadBytes { get; }

    internal string Results { get; }

    internal PlacementSchedule Schedule { get; }

    internal static async Task<PlacementSweep> ReadAsync(CancellationToken token)
    {
        var path = Required("SQUIRIX_SWEEP_MANIFEST");
        var raw = await File.ReadAllBytesAsync(path, token);
        var input = JsonNode.Parse(raw)!.AsObject();
        var mode = Required("SQUIRIX_SWEEP_MODE");
        var groups = int.Parse(Required("SQUIRIX_SWEEP_GROUPS"), CultureInfo.InvariantCulture);
        var results = Required("SQUIRIX_DYNAMIC_TEST_RESULTS");
        var run = new PlacementSweep(input, mode, groups, results);
        if (!PlacementComparison.Counts(input).Contains(groups))
            throw new InvalidDataException("Group count is outside the planned sweep.");
        if (!string.Equals(input["revision"]!.GetValue<string>(), Required("SQUIRIX_REBALANCE_REVISION"), StringComparison.Ordinal) ||
            !File.Exists(Required("SQUIRIX_TEST_SERVER_HOST")))
            throw new InvalidDataException("Wrong revision or missing placement host.");

        _ = Directory.CreateDirectory(results);
        using var output = File.OpenHandle(Path.Join(results, "manifest.json"), FileMode.CreateNew, FileAccess.Write, FileShare.None, FileOptions.Asynchronous);
        await RandomAccess.WriteAsync(output, raw, 0, token);
        return run;
    }

    internal static string Required(string name)
    {
        var setting = Environment.GetEnvironmentVariable(name);
        return string.IsNullOrWhiteSpace(setting) ? throw new InvalidDataException($"Missing {name}.") : setting;
    }

    internal void Configure(JsonObject genesis)
    {
        var budget = genesis["PlacementBudget"]!;
        if (budget["ReplicaCount"]!.GetValue<int>() != Replicas || budget["Hosts"]!.AsArray().Count != Replicas)
            throw new InvalidDataException("The manifest must preserve the replication factor.");

        genesis["InitialGroups"] = Groups;
        foreach (var host in budget["Hosts"]!.AsArray())
            host!["Foreground"] = _input["foreground"]!.DeepClone();
    }

    internal string[] Keys()
    {
        var keys = new string[4096];
        for (var i = 0; i < keys.Length; i++)
        {
            var index = Workload switch
            {
                "hot" => 0,
                "skewed" when i < 3584 => i % 16,
                _ => i,
            };
            var suffix = index.ToString(CultureInfo.InvariantCulture);
            keys[i] = string.Equals(Workload, "tagged", StringComparison.Ordinal) ? "{placement}" + suffix : "placement-" + suffix;
        }

        return keys;
    }
}
