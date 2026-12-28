#:property TargetFramework=net10.0
#:property PublishAot=false
#:property UseAppHost=false
#:property ImplicitUsings=disable

using System;
using System.Collections.Generic;
using System.IO;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;

var directory = args[0];
foreach (var replicas in new[] { 3, 5 })
{
    using var resp = JsonDocument.Parse(await File.ReadAllBytesAsync(Path.Join(directory, $"{replicas}-replicas-resp-handoff.json"), CancellationToken.None).ConfigureAwait(false));
    var result = resp.RootElement;
    if (result.GetProperty("replicas").GetInt32() != replicas)
        throw new InvalidDataException($"Unexpected replication factor for RF{replicas}.");

    CheckTraffic(result.GetProperty("beforeJoin"), replicas, "beforeJoin");
    CheckTraffic(result.GetProperty("afterMove"), replicas + 1, "afterMove");
    CheckTraffic(result.GetProperty("afterExit"), replicas + 1, "afterExit");
    var recovery = result.GetProperty("recovery");
    var writes = result.GetProperty("joinObservation").GetProperty("movingWrites").GetInt64();
    await ReportAsync($"RF{replicas} RESP completed {writes} moving-key writes during join.", recovery).ConfigureAwait(false);

    using var native = JsonDocument.Parse(await File.ReadAllBytesAsync(Path.Join(directory, $"{replicas}-replicas-handoff.timing.json"), CancellationToken.None).ConfigureAwait(false));
    var timing = native.RootElement;
    if (timing.GetProperty("duringJoin").GetProperty("moving").GetProperty("writes").GetInt64() <= 0 ||
        timing.GetProperty("afterRecovery").GetProperty("moving").GetProperty("reads").GetInt64() <= 0)
        throw new InvalidDataException($"Missing Native handoff measurements for RF{replicas}.");

    await ReportAsync($"RF{replicas} Native.", timing).ConfigureAwait(false);
}

static void CheckTraffic(JsonElement phase, int expectedGroups, string name)
{
    var groups = new HashSet<string>(StringComparer.Ordinal);
    foreach (var route in phase.GetProperty("groups").EnumerateArray())
    {
        var group = route.GetProperty("group").GetString();
        if (string.IsNullOrWhiteSpace(group) || !groups.Add(group) ||
            route.GetProperty("wrongIngressReadForwards").GetInt64() != 1 ||
            route.GetProperty("wrongIngressWriteForwards").GetInt64() != 1 ||
            route.GetProperty("nativeRequests").GetInt64() != 2 || route.GetProperty("respRequests").GetInt64() != 2 ||
            route.GetProperty("forwards").GetInt64() != 0 || route.GetProperty("redirects").GetInt64() != 0)
            throw new InvalidDataException($"Invalid direct GET/SET evidence during {name} for group {group}.");
    }

    if (groups.Count != expectedGroups)
        throw new InvalidDataException($"{name} recorded {groups.Count} groups, expected {expectedGroups}.");

    var reads = phase.GetProperty("reads").GetInt64();
    var writes = phase.GetProperty("writes").GetInt64();
    var refusedReads = phase.GetProperty("readRefusals").GetInt64();
    var refusedWrites = phase.GetProperty("writeRefusals").GetInt64();
    if (reads != 32 || writes != 32 || refusedReads < 0 || refusedWrites < 0 ||
        phase.GetProperty("requests").GetInt64() != checked(reads + writes + refusedReads + refusedWrites) ||
        phase.GetProperty("redirects").GetInt64() != 0 || phase.GetProperty("forwards").GetInt64() != 0)
        throw new InvalidDataException($"Incomplete RESP accounting during {name}.");
}

static async Task ReportAsync(string label, JsonElement measurement)
{
    var authority = measurement.GetProperty("authorityObservedMs").GetDouble();
    var read = measurement.GetProperty("firstSuccessfulReadMs").GetDouble();
    if (!(authority > 0 && read > 0 && double.IsFinite(authority) && double.IsFinite(read)))
        throw new InvalidDataException($"Incomplete recovery measurements for {label}");

    var message = $"{label} New authority observed at {authority:F0} ms, first successful read at {read:F0} ms.";
    Console.WriteLine(message);
    if (Environment.GetEnvironmentVariable("GITHUB_STEP_SUMMARY") is { Length: > 0 } summary)
        await File.AppendAllTextAsync(summary, message + Environment.NewLine, CancellationToken.None).ConfigureAwait(false);
}
