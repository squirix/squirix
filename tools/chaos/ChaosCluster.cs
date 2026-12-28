using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using System.Xml;

namespace Squirix.Tools;

/// <summary>Runs isolated process faults and collects the client, journal and leadership evidence.</summary>
internal sealed class ChaosCluster
{
    private readonly ChaosSession session;
    private readonly ChaosClusterSetup setup;
    private readonly ChaosClusterFaults faults;

    /// <summary>Initializes a new instance of the <see cref="ChaosCluster"/> class.</summary>
    /// <param name="options">Configuration and evidence destination.</param>
    /// <param name="command">The bounded runner for local process commands.</param>
    internal ChaosCluster(ChaosOptions options, Func<string[], string, TimeSpan, bool, CancellationToken, Task<(string Output, string Error)>> command)
    {
        this.session = new ChaosSession(options, command);
        this.setup = new ChaosClusterSetup(this.session);
        this.faults = new ChaosClusterFaults(this.session);
    }

    /// <summary>Runs the scenario, preserving its evidence and cleaning up all owned resources.</summary>
    /// <param name="cancellationToken">Cancels the scenario and begins cleanup.</param>
    /// <returns>A task that completes after the scenario and cleanup.</returns>
    /// <exception cref="IOException">An existing output directory cannot be reused.</exception>
    internal async Task RunAsync(CancellationToken cancellationToken)
    {
        if (Directory.Exists(this.session.Options.Output))
            throw new IOException($"The evidence directory already exists: {this.session.Options.Output}");

        _ = Directory.CreateDirectory(this.session.Options.Output);
        this.session.Started = Stopwatch.GetTimestamp();
        this.session.Cancellation = cancellationToken;
        try
        {
            await this.setup.StartAsync().ConfigureAwait(false);
            await this.WaitForControlAsync("target-group").ConfigureAwait(false);
            var group = await File.ReadAllTextAsync(Path.Join(this.session.ControlDirectory, "target-group"), this.session.Cancellation).ConfigureAwait(false);
            if (!Guid.TryParseExact(group, "N", out var groupId) || groupId == Guid.Empty)
                throw new IOException("The client did not report a valid data group.");

            this.session.TargetGroup = group;
            await this.session.RecordAsync("target-group", new JsonObject { ["group"] = group }).ConfigureAwait(false);
            if (this.session.DiskRecovery)
                await this.RunDiskRecoveryAsync().ConfigureAwait(false);
            else
                await this.RunScheduleAsync().ConfigureAwait(false);

            await this.FinishClientAsync().ConfigureAwait(false);
        }
        catch (Exception failure)
        {
            this.session.Cancellation = CancellationToken.None;
            try
            {
                await this.RecordFailureAsync("failed", failure).ConfigureAwait(false);
                try
                {
                    await this.AbortClientAsync().ConfigureAwait(false);
                }
                catch (Exception error) when (ChaosSession.IsCommandFailure(error))
                {
                    await ReportAsync($"Could not flush the client history: {error.Message}").ConfigureAwait(false);
                }
            }
            finally
            {
                await this.FinishCleanupAsync(true).ConfigureAwait(false);
            }

            throw;
        }

        await this.FinishCleanupAsync(false).ConfigureAwait(false);
    }

    /// <summary>Capture replicated SET effects while all server processes are stopped.</summary>
    /// <param name="recovered">Whether every register has been read through the restored quorum.</param>
    /// <returns>A task that completes once the audit has produced register evidence.</returns>
    /// <exception cref="IOException">A voter volume is missing or the audit produced no evidence.</exception>
    internal async Task ReadCommittedEffectsAsync(bool recovered)
    {
        var audit = this.session.Name + (recovered ? "-audit" : "-checkpoint");
        var evidence = recovered ? "register-effects.json" : "register-checkpoint.json";

        // This offline reader has no certificate mount. Only networked containers need start.sh to install the CA.
        var args = new List<string>
        {
            "run", "--name", audit, "--network", "none", "--entrypoint", "dotnet",
            "--mount", $"type=bind,src={this.session.ControlDirectory},dst=/control",
            "-e", "SQUIRIX_CHAOS_CONTROL=/control",
            "-e", recovered ? "SQUIRIX_AUDIT_PHASE=recovered" : "SQUIRIX_AUDIT_PHASE=checkpoint",
            "-e", $"SQUIRIX_AUDIT_REPLICAS={this.session.Nodes.Length}",
        };
        for (var i = 0; i < this.session.Nodes.Length; i++)
        {
            string source;
            if (this.session.LeaderExit)
            {
                const string format = """{{range .Mounts}}{{if eq .Destination "/data"}}{{.Name}}{{end}}{{end}}""";
                var volume = (await this.session.DockerAsync(["inspect", "-f", format, this.session.Nodes[i]]).ConfigureAwait(false)).Trim();
                if (!IsVolumeName(volume))
                    throw new IOException($"Missing anonymous data volume for {this.session.Nodes[i]}.");

                source = $"type=volume,src={volume},volume-nocopy";
            }
            else
            {
                source = $"type=bind,src={Path.Join(this.session.NodeDirectory(i), "data")}";
            }

            args.AddRange(["--mount", $"{source},dst=/voter{i},readonly"]);
        }

        args.AddRange([
            this.session.Options.Image, "/app/client/Squirix.ChaosTests.dll",
            "--treenode-filter", "/*/*/ProcessChaosTests/ReadStoppedVoters", "--minimum-expected-tests", "1",
            "--zero-tests-policy", "strict", "--report-trx", "--results-directory", recovered ? "/control/audit" : "/control/checkpoint",
        ]);
        this.session.Created.Add(audit);
        _ = await this.session.DockerAsync([.. args]).ConfigureAwait(false);
        if (!File.Exists(Path.Join(this.session.ControlDirectory, evidence)))
            throw new IOException("Stopped voters produced no committed register evidence.");

        await this.session.RecordAsync(recovered ? "register-effects-captured" : "register-checkpoint-captured").ConfigureAwait(false);
    }

    private static Task ReportAsync(string message) => Console.Error.WriteLineAsync(message.AsMemory(), CancellationToken.None);

    private static bool IsVolumeName(string volume)
    {
        if (volume.Length != 64)
            return false;

        foreach (var character in volume)
        {
            if (!char.IsAsciiHexDigit(character))
                return false;
        }

        return true;
    }

    private async Task FinishCleanupAsync(bool scenarioFailed)
    {
        this.session.Cancellation = CancellationToken.None;
        try
        {
            await this.CleanupAsync().ConfigureAwait(false);
        }
        catch (IOException failure)
        {
            await this.RecordFailureAsync("cleanup-failed", failure).ConfigureAwait(false);
            if (!scenarioFailed)
                throw;

            await ReportAsync(failure.Message).ConfigureAwait(false);
        }
    }

    private async Task RunScheduleAsync()
    {
        for (var index = 0; index < this.session.Plan.Count; index++)
        {
            await this.WaitForControlAsync($"{index}.ready").ConfigureAwait(false);
            var (kind, planned) = this.session.Plan[index];
            var (nodes, before) = await this.faults.TargetLeaderAsync(kind, planned).ConfigureAwait(false);
            var record = ChaosEvidence.Step(kind, nodes, before);
            await this.session.RecordAsync("fault-start", record).ConfigureAwait(false);
            var faultStart = Stopwatch.GetTimestamp();
            await this.faults.FaultAsync(kind, nodes).ConfigureAwait(false);
            await this.session.RecordAsync("fault-active", record).ConfigureAwait(false);
            var active = Stopwatch.GetTimestamp();
            if (string.Equals(kind, "partition", StringComparison.Ordinal))
                await this.session.SignalAsync($"{index}.partition", record["nodes"]!.ToJsonString()).ConfigureAwait(false);
            await this.session.SignalAsync($"{index}.active", "active").ConfigureAwait(false);
            if (this.session.DnsLoss)
                await this.faults.RequireWithdrawnAsync(nodes[0]).ConfigureAwait(false);

            var replaced = await this.faults.AwaitReplacementAsync(nodes[0], before, faultStart).ConfigureAwait(false);
            if (ChaosSchedule.IsExit(kind))
            {
                await this.session.RecordAsync("replacement-observed", new JsonObject
                {
                    ["kind"] = kind,
                    ["elapsed_ms"] = Stopwatch.GetElapsedTime(faultStart, replaced).TotalMilliseconds,
                }).ConfigureAwait(false);
                if (this.session.LeaderExit)
                {
                    var witnesses = await this.faults.TransferWitnessesAsync(kind, nodes, before!).ConfigureAwait(false);
                    await this.session.RecordAsync("transfer-witnesses", new JsonObject { ["kind"] = kind, ["targets"] = witnesses }).ConfigureAwait(false);
                }
            }

            if (index == this.session.ClientProbeStep)
            {
                await this.session.SignalAsync($"{index}.probe-start", string.Empty).ConfigureAwait(false);
                await this.WaitForControlAsync($"{index}.probe-done").ConfigureAwait(false);
                await this.session.RecordAsync("client-recovered-before-heal", new JsonObject
                {
                    ["kind"] = kind,
                    ["elapsed_ms"] = Stopwatch.GetElapsedTime(faultStart).TotalMilliseconds,
                }).ConfigureAwait(false);
            }

            var remaining = TimeSpan.FromSeconds(this.session.Options.FaultSeconds) - Stopwatch.GetElapsedTime(active);
            if (remaining > TimeSpan.Zero)
                await this.session.SleepAsync(remaining).ConfigureAwait(false);

            await this.session.SignalAsync($"{index}.closing", "closing").ConfigureAwait(false);
            await this.WaitForControlAsync($"{index}.overlap").ConfigureAwait(false);
            var path = Path.Join(this.session.ControlDirectory, $"{index}.overlap");
            var observation = await File.ReadAllTextAsync(path, this.session.Cancellation).ConfigureAwait(false);
            var witness = record.DeepClone().AsObject();
            witness["window"] = JsonNode.Parse(observation);
            await this.session.RecordAsync("fault-window", witness).ConfigureAwait(false);
            await this.faults.HealAsync(kind, nodes[0]).ConfigureAwait(false);
            await this.session.RecordAsync("healed", record).ConfigureAwait(false);
            await this.session.SleepAsync(TimeSpan.FromSeconds(10)).ConfigureAwait(false);
            await this.AwaitRecoveryAsync().ConfigureAwait(false);
            await this.session.RequireRunningNodesAsync("Node did not recover: ").ConfigureAwait(false);
            await this.session.SignalAsync($"{index}.done", "done").ConfigureAwait(false);
        }

        await this.WaitForControlAsync("register-writers-stopped").ConfigureAwait(false);
        await this.session.RecordAsync("register-writers-stopped").ConfigureAwait(false);
        await this.RestartClusterAsync().ConfigureAwait(false);
        await this.WaitForControlAsync("register-readback-complete").ConfigureAwait(false);
        await this.session.RecordAsync("register-readback-complete").ConfigureAwait(false);
        await this.RestartClusterAsync(true).ConfigureAwait(false);
    }

    private async Task RestartClusterAsync(bool recovered = false)
    {
        // Establish an actual all-down interval. A multi-container restart can overlap stop and start.
        _ = await this.session.DockerAsync(["stop", "--timeout", "20", .. this.session.Nodes]).ConfigureAwait(false);
        foreach (var node in this.session.Nodes)
        {
            var state = (await this.session.InspectStateAsync(node, "Status").ConfigureAwait(false)).Trim();
            if (!string.Equals(state, "exited", StringComparison.Ordinal))
                throw new IOException($"Expected all range hosts to stop before recovery. {node} reported {state}.");
        }

        await this.session.RecordAsync(recovered ? "recovered-nodes-stopped" : "all-nodes-stopped").ConfigureAwait(false);
        if (!this.session.DiskRecovery)
            await this.ReadCommittedEffectsAsync(recovered).ConfigureAwait(false);
        _ = await this.session.DockerAsync(["start", .. this.session.Nodes]).ConfigureAwait(false);
        await this.session.RecordAsync(recovered ? "audit-restart" : "full-cluster-restart").ConfigureAwait(false);
        await this.AwaitReadyAsync().ConfigureAwait(false);
        await this.session.SignalAsync(recovered ? "register-audit-ready" : "cluster-restarted", "restarted").ConfigureAwait(false);
    }

    private async Task WaitForControlAsync(string signal)
    {
        _ = await this.session.WaitAsync(
            async () =>
            {
                await this.ClientAliveAsync().ConfigureAwait(false);
                return File.Exists(Path.Join(this.session.ControlDirectory, signal));
            },
            120,
            $"client did not signal {signal}").ConfigureAwait(false);
    }

    private async Task AwaitReadyAsync()
    {
        _ = await this.session.WaitAsync(
            async () =>
            {
                await this.ClientAliveAsync().ConfigureAwait(false);
                for (var index = 0; index < this.session.Nodes.Length; index++)
                {
                    if (await this.faults.ProbeAsync(index, "/health/ready", [200]).ConfigureAwait(false) == null)
                        return false;
                }

                return true;
            },
            90,
            "Nodes did not become ready after restart").ConfigureAwait(false);
    }

    private async Task AwaitRecoveryAsync()
    {
        var remaining = new bool[this.session.Nodes.Length];
        Array.Fill(remaining, true);
        _ = await this.session.WaitAsync(
            async () =>
            {
                await this.ClientAliveAsync().ConfigureAwait(false);
                var all = true;
                for (var index = 0; index < remaining.Length; index++)
                {
                    if (remaining[index] && await this.faults.ProbeAsync(index, "/health/live", [200]).ConfigureAwait(false) != null)
                        remaining[index] = false;

                    all &= !remaining[index];
                }

                return all;
            },
            90,
            "Not all node endpoints recovered within 90 seconds").ConfigureAwait(false);
        await this.session.RecordAsync("endpoints-recovered").ConfigureAwait(false);
    }

    private async Task FinishClientAsync()
    {
        _ = await this.session.WaitAsync(
            async () => string.Equals((await this.session.InspectStateAsync(this.session.Client, "Running").ConfigureAwait(false)).Trim(), "false", StringComparison.Ordinal),
            120,
            "client did not finish").ConfigureAwait(false);
        var code = (await this.session.InspectStateAsync(this.session.Client, "ExitCode").ConfigureAwait(false)).Trim();
        if (!string.Equals(code, "0", StringComparison.Ordinal))
            throw new IOException($"Client test failed with exit code {code}");

        var reports = Directory.GetFiles(Path.Join(this.session.ControlDirectory, "results"), "*.trx");
        if (reports.Length != 1)
            throw new IOException("Expected exactly one TRX report.");

        var document = new XmlDocument();
        document.LoadXml(await File.ReadAllTextAsync(reports[0], this.session.Cancellation).ConfigureAwait(false));
        var counters = document.SelectSingleNode("//*[local-name()='Counters']") as XmlElement;
        if (!string.Equals(counters?.GetAttribute("total"), "1", StringComparison.Ordinal)
            || !string.Equals(counters?.GetAttribute("passed"), "1", StringComparison.Ordinal))
            throw new IOException("Expected exactly one passing chaos test.");

        await this.session.RecordAsync("passed").ConfigureAwait(false);
    }

    private async Task AbortClientAsync()
    {
        if (!this.session.Created.Contains(this.session.Client) || !Directory.Exists(this.session.ControlDirectory))
            return;

        await this.session.SignalAsync("abort", "abort").ConfigureAwait(false);
        try
        {
            _ = await this.session.WaitAsync(
                async () => !ChaosSession.IsRunning(await this.session.InspectStateAsync(this.session.Client, "Running", false).ConfigureAwait(false)),
                15,
                "Client did not flush its history").ConfigureAwait(false);
        }
        catch (TimeoutException error)
        {
            await this.session.RecordAsync("history-flush-timeout", new JsonObject { ["message"] = error.Message }).ConfigureAwait(false);
        }
    }

    private async Task CleanupAsync()
    {
        var failures = new List<string>();
        for (var index = this.session.Created.Count - 1; index >= 0; index--)
        {
            var node = this.session.Created[index];
            try
            {
                var present = await this.session.DockerAsync(["ps", "-aq", "--filter", $"name=^/{node}$"]).ConfigureAwait(false);
                if (string.IsNullOrWhiteSpace(present))
                    continue;
            }
            catch (Exception error) when (ChaosSession.IsCommandFailure(error))
            {
                failures.Add($"inspect container {node}: {error.Message}");
            }

            try
            {
                var log = await this.session.DockerAsync(["logs", "--timestamps", node]).ConfigureAwait(false);
                await File.WriteAllTextAsync(Path.Join(this.session.Options.Output, $"{node}.log"), log, this.session.Cancellation).ConfigureAwait(false);
            }
            catch (Exception error) when (ChaosSession.IsCommandFailure(error))
            {
                failures.Add($"collect logs for {node}: {error.Message}");
            }

            await CleanupCommandAsync($"remove container {node}", ["docker", "rm", "-f", "-v", node]).ConfigureAwait(false);
        }

        if (this.session.NetworkCreated)
            await CleanupCommandAsync($"remove network {this.session.Name}", ["docker", "network", "rm", this.session.Name]).ConfigureAwait(false);

        for (var index = this.session.Mounted.Count - 1; index >= 0; index--)
        {
            var mount = this.session.Mounted[index];
            await CleanupCommandAsync($"unmount {mount}", this.session.PrivilegedArguments(["umount", mount])).ConfigureAwait(false);
        }

        if (failures.Count != 0)
            throw new IOException($"Cleanup failed: {string.Join("; ", failures)}");

        async Task CleanupCommandAsync(string description, string[] arguments)
        {
            try
            {
                _ = await this.session.CommandAsync(arguments).ConfigureAwait(false);
            }
            catch (Exception error) when (ChaosSession.IsCommandFailure(error))
            {
                failures.Add($"{description}: {error.Message}");
            }
        }
    }

    private async Task ClientAliveAsync()
    {
        if (!ChaosSession.IsRunning(await this.session.InspectStateAsync(this.session.Client, "Running").ConfigureAwait(false)))
            throw new IOException("Client exited before the schedule completed: " + await this.session.DockerAsync(["logs", this.session.Client]).ConfigureAwait(false));
    }

    private async Task RunDiskRecoveryAsync()
    {
        await this.WaitForControlAsync("disk-ready").ConfigureAwait(false);
        await this.session.RecordAsync("confirmed-values-written").ConfigureAwait(false);
        var (kind, planned) = this.session.Plan[0];
        var (nodes, leader) = await this.faults.TargetLeaderAsync(kind, planned).ConfigureAwait(false);
        await this.faults.FaultAsync(kind, nodes).ConfigureAwait(false);
        var step = ChaosEvidence.Step(kind, nodes, leader);
        await this.session.RecordAsync("fault-active", step).ConfigureAwait(false);
        var since = (TimeProvider.System.GetUtcNow() - DateTimeOffset.UnixEpoch).TotalSeconds.ToString("F7", CultureInfo.InvariantCulture);
        await this.session.SignalAsync("disk-full", "full").ConfigureAwait(false);
        await this.WaitForControlAsync("write-refused").ConfigureAwait(false);
        var failure = await File.ReadAllTextAsync(Path.Join(this.session.ControlDirectory, "write-refused"), this.session.Cancellation).ConfigureAwait(false);
        await this.session.RecordAsync("write-refused", new JsonObject { ["failure"] = failure }).ConfigureAwait(false);
        await this.faults.ConfirmDiskWriteFailureAsync(nodes[0], since).ConfigureAwait(false);
        await this.faults.ReplaceWhileFullAsync(nodes, leader).ConfigureAwait(false);
        await this.faults.HealAsync(kind, nodes[0]).ConfigureAwait(false);
        await this.session.RecordAsync("healed", step).ConfigureAwait(false);
        await this.AwaitReadyAsync().ConfigureAwait(false);
        await this.session.SignalAsync("owner-restarted", "restarted").ConfigureAwait(false);
        await this.WaitForControlAsync("recovery-verified").ConfigureAwait(false);
        await this.session.RecordAsync("confirmed-values-recovered-and-new-write-acknowledged").ConfigureAwait(false);
        await this.RestartClusterAsync().ConfigureAwait(false);
    }

    private async Task RecordFailureAsync(string name, Exception failure)
    {
        try
        {
            var details = new JsonObject { ["message"] = failure.Message };
            if (string.Equals(name, "failed", StringComparison.Ordinal))
                details["output"] = ToolCommand.GetFailureOutput(failure);

            await this.session.RecordAsync(name, details).ConfigureAwait(false);
        }
        catch (Exception error) when (ChaosSession.IsCommandFailure(error))
        {
            await ReportAsync($"Could not record {name}: {error.Message}").ConfigureAwait(false);
        }
    }
}
