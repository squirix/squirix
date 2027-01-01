#!/usr/bin/env dotnet
#:property TargetFramework=net10.0
#:property PublishAot=false
#:property UseAppHost=false
#:property ImplicitUsings=disable
#:include ../internal/shared/ToolCommand.cs
#:include ../internal/shared/ToolJson.cs
#:include ChaosCluster.cs
#:include ChaosClusterSetup.cs
#:include ChaosClusterFaults.cs
#:include ChaosEvidence.cs
#:include ChaosOptions.cs
#:include ChaosSchedule.cs
#:include ChaosSession.cs

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Tools;

var scratch = Directory.CreateTempSubdirectory("squirix-chaos-controls-");
try
{
    ReplaySchedule();
    CheckDynamicSettings();
    ParseEvidence();
    await InspectFaultsAsync(scratch.FullName).ConfigureAwait(false);
    await CheckStoppedVotersAsync(scratch.FullName, "chaos", 3).ConfigureAwait(false);
    await CheckStoppedVotersAsync(scratch.FullName, "chaos", 5).ConfigureAwait(false);
    await CheckStoppedVotersAsync(scratch.FullName, "leader-exit", 3).ConfigureAwait(false);
    await CheckStoppedVotersAsync(scratch.FullName, "leader-exit", 5).ConfigureAwait(false);
    await PreserveFailureAfterCleanupAsync(scratch.FullName).ConfigureAwait(false);
    await Console.Out.WriteLineAsync("Chaos runner controls passed.".AsMemory(), CancellationToken.None).ConfigureAwait(false);
}
finally
{
    scratch.Delete(true);
}

static void ReplaySchedule()
{
    var rf3 = ChaosSchedule.Build(1478, 3, "chaos");
    var rf5 = ChaosSchedule.Build(1478, 5, "chaos");
    string[] kinds = ["bridge", "clock", "partition", "kill", "graceful-stop", "latency", "one-way", "disk-full", "pause"];
    int[][] expected3 = [[0, 1, 2], [2, 1, 0], [0, 1, 2], [2, 0, 1], [1, 0, 2], [1, 0, 2], [1, 2, 0], [0, 2, 1], [1, 2, 0]];
    int[][] expected5 =
    [
        [3, 1, 0, 2, 4], [2, 0, 1, 3, 4], [1, 3, 2, 0, 4], [3, 2, 1, 4, 0], [2, 3, 4, 1, 0],
        [3, 0, 4, 2, 1], [0, 3, 1, 2, 4], [3, 2, 0, 1, 4], [1, 2, 4, 3, 0],
    ];
    for (var index = 0; index < kinds.Length; index++)
    {
        Check(
            string.Equals(rf3[index].Kind, kinds[index], StringComparison.Ordinal) && string.Equals(rf5[index].Kind, kinds[index], StringComparison.Ordinal)
            && rf3[index].Nodes.AsSpan().SequenceEqual(expected3[index]) && rf5[index].Nodes.AsSpan().SequenceEqual(expected5[index]),
            "The recorded seed must reproduce the original RF3 and RF5 schedules.");
    }

    var exit = ChaosSchedule.Build(1478, 3, "leader-dns-loss");
    Check(
        exit.Count == 2 && exit[0].Nodes.AsSpan().SequenceEqual(rf3[3].Nodes) && exit[1].Nodes.AsSpan().SequenceEqual(rf3[4].Nodes),
        "Exit-only scenarios retain the original two exit faults and their order.");
    var disk = ChaosSchedule.Build(0, 3, "disk-recovery");
    Check(
        disk.Count == 1 && disk[0].Nodes.AsSpan().SequenceEqual([1, 0, 2]),
        "The RF3 disk recovery plan keeps the original node order before choosing the current leader.");
}

static void CheckDynamicSettings()
{
    var clusterId = Guid.NewGuid();
    string[] nodes = ["c-n0", "c-n1", "c-n2", "c-n3", "c-n4"];
    foreach (var replicas in new[] { 3, 5 })
    {
        var addresses = nodes[..replicas];
        var genesis = ChaosClusterSetup.CreateGenesis(clusterId, addresses);
        var voters = genesis["Voters"]!.AsArray();
        var members = genesis["DataMembers"]?.AsArray();
        var budget = genesis["PlacementBudget"]!;
        var hosts = budget["Hosts"]!.AsArray();
        Check(
            genesis["Version"]!.GetValue<int>() == 2 && genesis["InitialGroups"]!.GetValue<int>() == replicas
            && budget["Version"]!.GetValue<int>() == 1 && budget["ReplicaCount"]!.GetValue<int>() == replicas
            && budget["MinimumDomains"]!.GetValue<int>() == replicas && budget["MinimumSurvivors"]!.GetValue<int>() == (replicas / 2) + 1
            && hosts.Count == replicas,
            "Range placement must admit a full voter set per founder group.");
        Check(voters.Count == 3 && (members?.Count ?? 0) == replicas - 3, "Genesis must separate metadata voters from additional data members.");

        var incarnations = new HashSet<Guid>();
        for (var index = 0; index < replicas; index++)
        {
            var member = index < voters.Count ? voters[index]! : members![index - voters.Count]!;
            var host = hosts[index]!;
            Check(
                JsonNode.DeepEquals(host["NodeId"], member["NodeId"]) && JsonNode.DeepEquals(host["Incarnation"], member["Incarnation"])
                && string.Equals(host["Host"]!.GetValue<string>(), addresses[index], StringComparison.Ordinal)
                && string.Equals(host["Domain"]!.GetValue<string>(), addresses[index], StringComparison.Ordinal)
                && host["Eligible"]!.GetValue<bool>(),
                "Each budget must be bound to one admitted founder disk and failure domain.");
            var settings = ChaosClusterSetup.CreateSettings(clusterId, addresses[index], index, replicas)["Squirix"]!["Cluster"]!.AsObject();
            Check(
                string.Equals(member["NodeId"]!.GetValue<string>(), settings["NodeId"]!.GetValue<string>(), StringComparison.Ordinal)
                && string.Equals(member["NativeAddress"]!.GetValue<string>(), settings["Uri"]!.GetValue<string>(), StringComparison.Ordinal)
                && string.Equals(member["PeerAddress"]!.GetValue<string>(), $"https://{addresses[index]}:5001/", StringComparison.Ordinal)
                && incarnations.Add(Guid.Parse(member["Incarnation"]!.GetValue<string>())),
                "Every process must have a distinct durable identity and use its advertised genesis endpoints.");
            Check(
                string.Equals(settings["ClusterId"]!.GetValue<string>(), genesis["ClusterId"]!.GetValue<string>(), StringComparison.Ordinal)
                && string.Equals(settings["GenesisManifestPath"]!.GetValue<string>(), "genesis.json", StringComparison.Ordinal)
                && settings["ReplicaCount"]!.GetValue<int>() == replicas
                && string.Equals(settings["DataDirectory"]!.GetValue<string>(), "/data/cluster", StringComparison.Ordinal)
                && settings["PersistenceEnabled"]!.GetValue<bool>()
                && settings["ReplicationEnabled"]!.GetValue<bool>()
                && settings["AutomaticFailoverEnabled"]!.GetValue<bool>()
                && settings["QuorumReadsEnabled"]!.GetValue<bool>()
                && !settings.ContainsKey("Peers"),
                "All process scenarios must use the same genesis catalog, quorum reads and automatic failover.");
        }
    }
}

static void ParseEvidence()
{
    const string authority = "squirix_replication_leader_authority{group=\"n0\"} 1\r\n";
    const string term = "squirix_replication_term{cache=\"main\",group=\"n0\"} 13\n";
    Check(ChaosEvidence.ParseLeader(authority + term, "n0") == 13, "An authoritative observation must return the matching term.");
    Check(ChaosEvidence.ParseLeader(term, "n0") == null, "A term alone is insufficient evidence.");
    Check(ChaosEvidence.ParseLeader(authority + term, "n1") == null, "Authority for a different group cannot satisfy a probe.");
    const string eventText = """{"EventId":4006,"Category":"Squirix.Server.Node.Services.ReplicaGroupCommitter","Exception":"GroupLogAppendUnconfirmedException: COMMIT_OUTCOME_UNKNOWN: operation '0123456789abcdef0123456789abcdef'. System.IO.IOException: No space left on device /data/cluster/range-data/replication/grp-6E30/group.log.1"}""";
    Check(
        ChaosEvidence.FindDiskWriteFailure(eventText.Replace("/data/cluster/range-data/", "/data/", StringComparison.Ordinal), "n0") == null,
        "A failure in an old-format storage tree cannot qualify the active range journal.");
    var failure = ChaosEvidence.FindDiskWriteFailure("irrelevant\n" + eventText, "n0");
    Check(
        string.Equals(failure?["operation_id"]?.GetValue<string>(), "0123456789abcdef0123456789abcdef", StringComparison.Ordinal),
        "The observed refusal must identify the exact operation and ENOSPC cause.");
    Check(ChaosEvidence.FindDiskWriteFailure(eventText, "n1") == null, "The refusal must come from the intended group's journal.");
    Check(
        ChaosEvidence.FindDiskWriteFailure(eventText.Replace("No space left on device", "permission denied", StringComparison.Ordinal), "n0") == null,
        "An unknown commit outcome without an ENOSPC cause is insufficient.");
}

static async Task InspectFaultsAsync(string output)
{
    var freeBlocks = new Queue<string>(["0", "1"]);
    var calls = new List<string[]>();
    var options = new ChaosOptions(3, "test", output, "synthetic", 1478, "chaos", 15);
    const string targetGroup = "1234567890ab8000a000112233445566";
    var session = new ChaosSession(options, CommandAsync) { Started = Stopwatch.GetTimestamp(), TargetGroup = targetGroup };
    var faults = new ChaosClusterFaults(session);
    await faults.FaultAsync("bridge", [0, 1, 2]).ConfigureAwait(false);
    Check(
        calls.Count == 4 && string.Equals(calls[0][^1], session.Nodes[2], StringComparison.Ordinal)
        && string.Equals(calls[2][^1], session.Nodes[0], StringComparison.Ordinal)
        && string.Equals(calls[1][3], "iptables", StringComparison.Ordinal) && string.Equals(calls[3][3], "iptables", StringComparison.Ordinal),
        "A bridge fault must refresh both addresses, cut both directions, and bypass the bridge node.");
    calls.Clear();
    _ = await MustFailAsync(() => faults.FaultAsync("disk-full", [0, 1, 2]), "available blocks").ConfigureAwait(false);
    _ = await MustFailAsync(() => faults.FaultAsync("graceful-stop", [0, 1, 2]), "exit code 137").ConfigureAwait(false);
    var planned = new[] { 0, 1, 2 };
    var (selected, leader) = await faults.TargetLeaderAsync("pause", planned).ConfigureAwait(false);
    Check(
        selected.AsSpan().SequenceEqual([2, 0, 1]) && planned.AsSpan().SequenceEqual([0, 1, 2])
        && leader?["term"]?.GetValue<long>() == 4
        && string.Equals(leader?["group"]?.GetValue<string>(), targetGroup, StringComparison.Ordinal),
        "Pause must target the unique observed leader and leave the recorded plan intact.");
    _ = await MustFailAsync(
        async () => _ = await faults.AwaitReplacementAsync(2, leader, Stopwatch.GetTimestamp() - (31 * Stopwatch.Frequency)).ConfigureAwait(false),
        "within 30 seconds of fault start").ConfigureAwait(false);
    calls.Clear();
    _ = await MustFailAsync(() => faults.ReplaceWhileFullAsync(planned, leader), "Missing disk fault leader").ConfigureAwait(false);
    Check(calls.Count == 0, "A mismatched disk victim must not be stopped.");
    var before = new JsonObject { ["node"] = 0, ["term"] = 3L, ["group"] = targetGroup };
    await faults.ReplaceWhileFullAsync(planned, before).ConfigureAwait(false);
    Check(
        string.Equals(calls[0][1], "kill", StringComparison.Ordinal) && string.Equals(calls[0][^1], session.Nodes[0], StringComparison.Ordinal)
        && calls.Exists(call => string.Equals(call[2], session.Nodes[2], StringComparison.Ordinal) && call[^1].Contains("/metrics", StringComparison.Ordinal))
        && !calls.Exists(static call => string.Equals(call[1], "restart", StringComparison.Ordinal)),
        "Election must be witnessed before the disk is healed.");
    Check(
        calls[^1].AsSpan().SequenceEqual(session.PrivilegedArguments(["stat", "-f", "-c", "%a", Path.Join(session.NodeDirectory(0), "data", "chaos-fill")])),
        "Check the stopped owner's disk after the replacement has been observed.");
    _ = await MustFailAsync(() => faults.ReplaceWhileFullAsync(planned, before), "Disk pressure ended").ConfigureAwait(false);

    Task<(string Output, string Error)> CommandAsync(string[] args, string directory, TimeSpan timeout, bool check, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        Check(string.Equals(directory, output, StringComparison.Ordinal) && timeout == TimeSpan.FromSeconds(120), "Chaos commands are bounded in the evidence directory.");
        Check(check || string.Equals(args[3], "sh", StringComparison.Ordinal), "Only HTTP diagnostics allow nonzero exits.");
        calls.Add(args);
        if (Array.IndexOf(args, "stat") >= 0 && args[^1].EndsWith("chaos-fill", StringComparison.Ordinal))
            return Task.FromResult((freeBlocks.Dequeue(), string.Empty));

        var answer = args[1] switch
        {
            "inspect" when args[3].Contains(".State.ExitCode", StringComparison.Ordinal) => "137",
            "inspect" => "test-container-address",
            "exec" when string.Equals(args[3], "stat", StringComparison.Ordinal) => "3",
            "exec" when args[^1].Contains("dd if=", StringComparison.Ordinal) => "No space left on device",
            "exec" when args[^1].Contains("/health/ready", StringComparison.Ordinal) => "HTTP/1.1 200 OK",
            "exec" when args[^1].Contains("/metrics", StringComparison.Ordinal) && args[2].EndsWith("-n2", StringComparison.Ordinal)
                => $"HTTP/1.1 200 OK\nsquirix_replication_leader_authority{{group=\"{targetGroup}\"}} 1\nsquirix_replication_term{{group=\"{targetGroup}\"}} 4",
            "exec" when args[^1].Contains("/metrics", StringComparison.Ordinal) => "HTTP/1.1 503 Unavailable",
            _ => string.Empty,
        };
        return Task.FromResult((answer, string.Empty));
    }
}

static async Task CheckStoppedVotersAsync(string scratch, string scenario, int replicas)
{
    var output = Path.Join(scratch, scenario, replicas.ToString(System.Globalization.CultureInfo.InvariantCulture));
    var control = Directory.CreateDirectory(Path.Join(output, "control")).FullName;
    var options = new ChaosOptions(replicas, "test", output, "synthetic", 1478, scenario, 15);
    var mountsChecked = false;
    var cluster = new ChaosCluster(options, CommandAsync);
    _ = await MustFailAsync(() => cluster.ReadCommittedEffectsAsync(false), "no committed register evidence").ConfigureAwait(false);
    Check(mountsChecked, "Expected initial checkpoint mounts.");
    await File.WriteAllTextAsync(Path.Join(control, "register-checkpoint.json"), "[]", CancellationToken.None).ConfigureAwait(false);
    mountsChecked = false;
    _ = await MustFailAsync(() => cluster.ReadCommittedEffectsAsync(true), "no committed register evidence").ConfigureAwait(false);
    Check(mountsChecked, "Expected all stopped data mounts.");

    Task<(string Output, string Error)> CommandAsync(string[] args, string directory, TimeSpan timeout, bool check, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        Check(
            string.Equals(directory, output, StringComparison.Ordinal) && check && timeout == TimeSpan.FromSeconds(120),
            "The offline audit must run bounded commands in the evidence directory.");
        if (string.Equals(args[1], "inspect", StringComparison.Ordinal))
            return Task.FromResult((new string('a', 64), string.Empty));

        var image = Array.IndexOf(args, options.Image);
        var entrypoint = Array.IndexOf(args, "--entrypoint");
        var recovered = File.Exists(Path.Join(control, "register-checkpoint.json"));
        Check(
            entrypoint > 1 && entrypoint + 1 < image && image + 1 < args.Length
            && string.Equals(args[entrypoint + 1], "dotnet", StringComparison.Ordinal)
            && string.Equals(args[image + 1], "/app/client/Squirix.ChaosTests.dll", StringComparison.Ordinal),
            "Stopped-voter audit must launch the test assembly directly without certificate setup.");
        Check(
            string.Equals(args[1], "run", StringComparison.Ordinal)
            && string.Equals(args[Array.IndexOf(args, "--network") + 1], "none", StringComparison.Ordinal)
            && Array.IndexOf(args, "/*/*/ProcessChaosTests/ReadStoppedVoters") >= 0
            && Array.IndexOf(args, recovered ? "SQUIRIX_AUDIT_PHASE=recovered" : "SQUIRIX_AUDIT_PHASE=checkpoint") >= 0
            && Array.IndexOf(args, recovered ? "/control/audit" : "/control/checkpoint") >= 0
            && Array.IndexOf(args, $"type=bind,src={control},dst=/control") >= 0,
            "Expected offline audit.");
        for (var i = 0; i < replicas; i++)
        {
            var source = string.Equals(scenario, "chaos", StringComparison.Ordinal)
                ? $"type=bind,src={Path.Join(output, i.ToString(System.Globalization.CultureInfo.InvariantCulture), "data")}"
                : $"type=volume,src={new string('a', 64)},volume-nocopy";
            Check(Array.IndexOf(args, $"{source},dst=/voter{i},readonly") >= 0, "Missing read-only voter.");
        }

        mountsChecked = true;
        return Task.FromResult((string.Empty, string.Empty));
    }
}

static async Task PreserveFailureAfterCleanupAsync(string scratch)
{
    var output = Path.Join(scratch, "cleanup-control");
    var calls = new List<string>();
    var options = new ChaosOptions(3, "test", output, "synthetic", 1478, "leader-dns-loss", 15);
    var cluster = new ChaosCluster(options, CommandAsync);
    var error = await MustFailAsync(() => cluster.RunAsync(CancellationToken.None), "start failed").ConfigureAwait(false);
    var evidence = JsonNode.Parse(await File.ReadAllTextAsync(Path.Join(output, "run.json"), CancellationToken.None).ConfigureAwait(false));
    var events = evidence!["events"]!.AsArray();
    Check(
        evidence["manifest_version"]!.GetValue<int>() == 2 && evidence["initial_groups"]!.GetValue<int>() == options.Replicas,
        "Run metadata must identify the active placement format and group count.");
    Check(
        error is IOException && calls.Contains("remove container") && calls.Contains("remove network")
        && string.Equals(events[^1]?["event"]?.GetValue<string>(), "cleanup-failed", StringComparison.Ordinal),
        "Inspection and log failures must still permit removal, and cleanup failures must preserve the primary failure.");

    Task<(string Output, string Error)> CommandAsync(string[] args, string directory, TimeSpan timeout, bool check, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        Check(
            string.Equals(directory, output, StringComparison.Ordinal) && check && timeout == TimeSpan.FromSeconds(120),
            "Startup and cleanup must preserve bounded command execution.");
        if (string.Equals(args[0], "openssl", StringComparison.Ordinal))
            return Task.FromResult((string.Empty, string.Empty));

        switch (args[1])
        {
            case "run":
                throw new IOException("start failed");
            case "ps" or "logs":
                throw new IOException("inspection or log collection failed");
            case "rm":
                calls.Add("remove container");
                break;
            case "network" when string.Equals(args[2], "rm", StringComparison.Ordinal):
                calls.Add("remove network");
                break;
            default:
                return Task.FromResult((string.Empty, string.Empty));
        }

        return Task.FromResult((string.Empty, string.Empty));
    }
}

static async Task<Exception> MustFailAsync(Func<Task> run, string detail)
{
    try
    {
        await run().ConfigureAwait(false);
    }
    catch (Exception error) when (error.Message.Contains(detail, StringComparison.Ordinal))
    {
        return error;
    }

    throw new InvalidOperationException($"Expected fault evidence containing {detail}.");
}

static void Check(bool condition, string message)
{
    if (!condition)
        throw new InvalidOperationException(message);
}
