using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;
using System.Threading.Tasks;

namespace Squirix.Tools;

/// <summary>Applies and observes faults in the test cluster.</summary>
internal sealed class ChaosClusterFaults
{
    private readonly ChaosSession session;

    internal ChaosClusterFaults(ChaosSession session)
    {
        this.session = session;
    }

    internal async Task<(int[] Nodes, JsonObject? Leader)> TargetLeaderAsync(string kind, int[] planned)
    {
        if (!this.session.DiskRecovery && !ChaosSchedule.IsExit(kind) && !string.Equals(kind, "pause", StringComparison.Ordinal))
            return (planned, null);

        JsonObject? observed = null;
        _ = await this.session.WaitAsync(
            async () =>
            {
                observed = await this.ObserveLeaderAsync().ConfigureAwait(false);
                return observed != null;
            },
            30,
            "No unique leader with authority before the fault").ConfigureAwait(false);
        var leader = observed!["node"]!.GetValue<int>();
        var order = new int[planned.Length];
        order[0] = leader;
        var next = 1;
        foreach (var node in planned)
        {
            if (node != leader)
                order[next++] = node;
        }

        return (order, observed);
    }

    internal async Task<long> AwaitReplacementAsync(int victim, JsonObject? before, long faultStarted)
    {
        if (before == null)
            return 0;

        JsonObject? observed = null;
        var polls = new JsonArray();
        var term = before["term"]!.GetValue<long>();
        long observedAt;
        try
        {
            observedAt = await this.session.WaitAsync(
                async () =>
                {
                    var observations = new JsonArray();
                    var elapsed = Stopwatch.GetElapsedTime(this.session.Started).TotalSeconds;
                    observed = await this.ObserveLeaderAsync(victim, observations).ConfigureAwait(false);
                    if (polls.Count == 5)
                        polls.RemoveAt(0);

                    polls.Insert(polls.Count, new JsonObject { ["elapsed"] = elapsed, ["observations"] = observations });
                    return observed?["term"]?.GetValue<long>() > term;
                },
                30,
                "No higher-term leader was observed within 30 seconds of fault start",
                faultStarted).ConfigureAwait(false);
        }
        catch (TimeoutException)
        {
            await this.session.RecordAsync("leader-replacement-timeout", new JsonObject { ["before"] = before.DeepClone(), ["polls"] = polls }).ConfigureAwait(false);
            throw;
        }

        await this.session.RecordAsync(
            "leader-replaced-before-resume",
            new JsonObject { ["before"] = before.DeepClone(), ["after"] = observed }).ConfigureAwait(false);
        return observedAt;
    }

    internal async Task<string?> ProbeAsync(int index, string path, int[] statuses)
    {
        try
        {
            return await this.HttpAsync(index, path, statuses).ConfigureAwait(false);
        }
        catch (Exception error) when (ChaosSession.IsCommandFailure(error))
        {
            return null;
        }
    }

    internal async Task<JsonArray> TransferWitnessesAsync(string kind, int[] order, JsonObject before)
    {
        var pattern = $"Processed leadership transfer for group {Regex.Escape(before["group"]!.GetValue<string>())} from term {before["term"]}(?![0-9])";
        var witness = new Regex(pattern, RegexOptions.CultureInvariant, TimeSpan.FromSeconds(1));
        var targets = new JsonArray();
        var graceful = string.Equals(kind, "graceful-stop", StringComparison.Ordinal);
        if (graceful)
            _ = await this.session.WaitAsync(ScanAsync, 5, "No transfer campaign logged after graceful stop").ConfigureAwait(false);
        else
            _ = await ScanAsync().ConfigureAwait(false);

        CheckWitnessCount(targets, graceful ? 1 : 0, kind);
        return targets;

        async Task<bool> ScanAsync()
        {
            targets.Clear();
            for (var index = 1; index < order.Length; index++)
            {
                var log = await this.session.DockerAsync(["logs", this.session.Nodes[order[index]]]).ConfigureAwait(false);
                var count = witness.Count(log);
                for (var match = 0; match < count; match++)
                {
                    JsonNode? target = order[index];
                    targets.Add(target);
                }
            }

            return targets.Count > 0;
        }
    }

    internal async Task FaultAsync(string kind, int[] order)
    {
        var index = order[0];
        var node = this.session.Nodes[index];
        switch (kind)
        {
            case "kill":
                _ = await this.session.DockerAsync(["kill", "--signal", "KILL", node]).ConfigureAwait(false);
                break;
            case "graceful-stop":
                _ = await this.session.DockerAsync(["stop", "--signal", "TERM", "--timeout", "20", node]).ConfigureAwait(false);
                var code = (await this.session.InspectStateAsync(node, "ExitCode").ConfigureAwait(false)).Trim();
                if (!string.Equals(code, "0", StringComparison.Ordinal))
                    throw new IOException($"Leader failed to exit gracefully: exit code {code}");
                break;
            case "pause":
                _ = await this.session.DockerAsync(["pause", node]).ConfigureAwait(false);
                break;
            case "partition" or "bridge" or "one-way":
                await this.PartitionAsync(kind, order).ConfigureAwait(false);
                break;
            case "latency":
                _ = await this.ExecAsync(index, ["tc", "qdisc", "add", "dev", "eth0", "root", "netem", "delay", "80ms", "20ms", "rate", "1mbit"]).ConfigureAwait(false);
                break;
            case "clock":
                var before = long.Parse((await this.ExecAsync(index, ["date", "+%s"]).ConfigureAwait(false)).Trim(), CultureInfo.InvariantCulture);
                await this.SetClockAsync(index, "+300").ConfigureAwait(false);
                var after = long.Parse((await this.ExecAsync(index, ["date", "+%s"]).ConfigureAwait(false)).Trim(), CultureInfo.InvariantCulture);
                if ((after - before) < 290)
                    throw new IOException("Clock step was not observed inside the node.");
                break;
            case "disk-full":
                await this.FillDiskAsync(index).ConfigureAwait(false);
                break;
            default:
                throw new ArgumentException($"Unknown fault: {kind}", nameof(kind));
        }
    }

    internal async Task HealAsync(string kind, int victim)
    {
        var node = this.session.Nodes[victim];
        switch (kind)
        {
            case "graceful-stop" or "kill":
                _ = await this.session.DockerAsync(["start", node]).ConfigureAwait(false);
                break;
            case "pause":
                _ = await this.session.DockerAsync(["unpause", node]).ConfigureAwait(false);
                break;
            case "partition" or "bridge" or "one-way":
                for (var index = 0; index < this.session.Nodes.Length; index++)
                    _ = await this.ExecAsync(index, ["iptables", "-F", "OUTPUT"]).ConfigureAwait(false);
                break;
            case "latency":
                _ = await this.ExecAsync(victim, ["tc", "qdisc", "del", "dev", "eth0", "root"]).ConfigureAwait(false);
                break;
            case "clock":
                await this.SetClockAsync(victim, "+0").ConfigureAwait(false);
                break;
            case "disk-full":
                _ = await this.session.PrivilegedAsync(["rm", Path.Join(this.session.NodeDirectory(victim), "data", "chaos-fill")]).ConfigureAwait(false);
                _ = await this.session.DockerAsync(["restart", node]).ConfigureAwait(false);
                break;
            default:
                throw new ArgumentException($"Unknown fault: {kind}", nameof(kind));
        }
    }

    internal async Task ReplaceWhileFullAsync(int[] nodes, JsonObject? leader)
    {
        var victim = nodes[0];
        if (leader == null || leader["node"]!.GetValue<int>() != victim ||
            !string.Equals(leader["group"]!.GetValue<string>(), this.session.TargetGroup, StringComparison.Ordinal))
            throw new InvalidDataException("Missing disk fault leader.");

        // The owner has already refused an actual write with ENOSPC. Keep the fill until election.
        var started = Stopwatch.GetTimestamp();
        await this.FaultAsync("kill", nodes).ConfigureAwait(false);
        _ = await this.AwaitReplacementAsync(victim, leader, started).ConfigureAwait(false);

        // The victim is stopped. Probe the same loop-mounted ext4 volume from the host before healing it.
        var fill = Path.Join(this.session.NodeDirectory(victim), "data", "chaos-fill");
        var available = (await this.session.PrivilegedAsync(["stat", "-f", "-c", "%a", fill]).ConfigureAwait(false)).Trim();
        if (!string.Equals(available, "0", StringComparison.Ordinal))
            throw new IOException($"Disk pressure ended before election was witnessed: {available} available blocks");

        await this.session.RecordAsync(
            "disk-full-after-election",
            new JsonObject { ["node"] = victim, ["group"] = this.session.TargetGroup, ["availableBlocks"] = 0 }).ConfigureAwait(false);
    }

    internal async Task RequireWithdrawnAsync(int victim)
    {
        var raw = await this.session.DockerAsync(["network", "inspect", this.session.Name]).ConfigureAwait(false);
        var network = JsonNode.Parse(raw)![0]!["Containers"]!.AsObject();
        var attached = new HashSet<string>(StringComparer.Ordinal);
        foreach (var (_, descriptor) in network)
            _ = attached.Add(descriptor!["Name"]!.GetValue<string>());

        for (var index = 0; index < this.session.Nodes.Length; index++)
        {
            if (attached.Contains(this.session.Nodes[index]) == (index == victim))
                throw new IOException("Expected only the stopped leader to lose its Docker network endpoint.");
        }

        await this.session.RecordAsync("leader-endpoint-withdrawn", new JsonObject { ["node"] = victim }).ConfigureAwait(false);
    }

    internal async Task ConfirmDiskWriteFailureAsync(int victim, string since)
    {
        var node = this.session.Nodes[victim];
        if (!ChaosSession.IsRunning(await this.session.InspectStateAsync(node, "Running").ConfigureAwait(false)))
            throw new IOException("The owner exited instead of refusing the disk write.");

        _ = await this.HttpAsync(victim, "/health/live", [200]).ConfigureAwait(false);
        JsonObject? evidence = null;
        _ = await this.session.WaitAsync(
            async () =>
            {
                var log = await this.session.DockerAsync(["logs", "--since", since, node]).ConfigureAwait(false);
                evidence = ChaosEvidence.FindDiskWriteFailure(log, this.session.TargetGroup);
                return evidence != null;
            },
            5,
            "The refused write has no owner-log ENOSPC cause in its request window").ConfigureAwait(false);
        evidence!["node"] = victim;
        await this.session.RecordAsync("disk-write-failure-confirmed", evidence).ConfigureAwait(false);
    }

    private static void CheckWitnessCount(JsonArray targets, int expected, string kind)
    {
        if (targets.Count != expected)
            throw new IOException($"Unexpected transfer campaigns after {kind}: {targets.ToJsonString()}");
    }

    private JsonArray DiagnosticMetrics(string metrics)
    {
        var lines = new JsonArray();
        var firstLabel = $"{{group=\"{this.session.TargetGroup}\"";
        var nextLabel = $",group=\"{this.session.TargetGroup}\"";
        var span = metrics.AsSpan();
        foreach (var range in span.Split('\n'))
        {
            var line = span[range].TrimEnd('\r');
            if (line.StartsWith("squirix_replication_", StringComparison.Ordinal)
                && (line.Contains(firstLabel, StringComparison.Ordinal) || line.Contains(nextLabel, StringComparison.Ordinal)))
            {
                JsonNode? text = line.ToString();
                lines.Add(text);
            }
        }

        return lines;
    }

    private async Task<JsonObject?> ObserveLeaderAsync(int excluded = -1, JsonArray? diagnostics = null)
    {
        JsonObject? leader = null;
        var count = 0;
        for (var index = 0; index < this.session.Nodes.Length; index++)
        {
            if (index == excluded)
                continue;

            var details = new JsonObject { ["node"] = index };
            diagnostics?.Insert(diagnostics.Count, details);
            string metrics;
            try
            {
                details["readiness"] = await this.HttpAsync(index, "/health/ready", [200, 503]).ConfigureAwait(false);
                metrics = await this.HttpAsync(index, "/metrics", [200]).ConfigureAwait(false);
            }
            catch (Exception error) when (ChaosSession.IsCommandFailure(error))
            {
                details["error"] = error.Message;
                await this.session.RecordAsync("diagnostic-unavailable", new JsonObject { ["node"] = index, ["message"] = error.Message }).ConfigureAwait(false);
                continue;
            }

            var term = ChaosEvidence.ParseLeader(metrics, this.session.TargetGroup);
            if (diagnostics != null)
            {
                details["metrics"] = DiagnosticMetrics(metrics);
                details["leader_term"] = term;
            }

            if (term is { } epoch)
            {
                count++;
                leader = new JsonObject { ["node"] = index, ["term"] = epoch, ["group"] = this.session.TargetGroup };
            }
        }

        return count == 1 ? leader : null;
    }

    private async Task<string> HttpAsync(int index, string path, int[] statuses)
    {
        var node = this.session.Nodes[index];
        var request = $"printf 'GET {path} HTTP/1.1\\r\\nHost: localhost\\r\\nConnection: close\\r\\n\\r\\n' | "
            + $"timeout 5 openssl s_client -quiet -connect 127.0.0.1:5002 -servername {node} "
            + $"-verify_hostname {node} -verify_return_error -CAfile /certs/ca.crt 2>/dev/null";
        var output = await this.session.DockerAsync(["exec", node, "sh", "-c", request], false).ConfigureAwait(false);
        foreach (var status in statuses)
        {
            if (output.StartsWith(string.Create(CultureInfo.InvariantCulture, $"HTTP/1.1 {status} "), StringComparison.Ordinal))
                return output;
        }

        throw new IOException($"Invalid diagnostic response from {node} for {path}: {output}");
    }

    private async Task FillDiskAsync(int index)
    {
        var output = await this.ExecAsync(index, ["sh", "-c", "LC_ALL=C dd if=/dev/zero of=/data/chaos-fill bs=4096 conv=fsync; test $? -ne 0"]).ConfigureAwait(false);
        if (!output.Contains("No space left on device", StringComparison.Ordinal))
            throw new IOException($"Disk full was not observed: {output}");

        var available = (await this.ExecAsync(index, ["stat", "-f", "-c", "%a", "/data"]).ConfigureAwait(false)).Trim();
        if (!string.Equals(available, "0", StringComparison.Ordinal))
            throw new IOException($"Disk full left {available} available blocks");
    }

    private async Task PartitionAsync(string kind, int[] order)
    {
        var minority = this.session.Options.Replicas / 2;
        var majority = string.Equals(kind, "bridge", StringComparison.Ordinal) ? minority + 1 : minority;
        for (var source = 0; source < minority; source++)
            for (var target = majority; target < order.Length; target++)
            {
                await this.CutAsync(order[source], order[target]).ConfigureAwait(false);
                if (!string.Equals(kind, "one-way", StringComparison.Ordinal))
                    await this.CutAsync(order[target], order[source]).ConfigureAwait(false);
            }
    }

    private async Task CutAsync(int source, int target)
    {
        var address = (await this.session.DockerAsync(["inspect", "-f", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}", this.session.Nodes[target]]).ConfigureAwait(false)).Trim();
        _ = await this.ExecAsync(source, ["iptables", "-A", "OUTPUT", "-d", address, "-p", "tcp", "--dport", "5001", "-j", "DROP"]).ConfigureAwait(false);
    }

    private async Task SetClockAsync(int victim, string value)
    {
        var path = Path.Join(this.session.NodeDirectory(victim), "clock");
        var pending = Path.ChangeExtension(path, ".pending");
        await File.WriteAllTextAsync(pending, value, this.session.Cancellation).ConfigureAwait(false);
        _ = await this.session.CommandAsync(["mv", "-f", "--", pending, path]).ConfigureAwait(false);
    }

    private Task<string> ExecAsync(int index, string[] arguments) => this.session.DockerAsync(["exec", this.session.Nodes[index], .. arguments]);
}
