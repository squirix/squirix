using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;

namespace Squirix.Tools;

/// <summary>Owns the resource names, evidence and command state for one chaos run.</summary>
internal sealed class ChaosSession
{
    private readonly Func<string[], string, TimeSpan, bool, CancellationToken, Task<(string Output, string Error)>> command;
    private readonly JsonArray events = [];

    internal ChaosSession(ChaosOptions options, Func<string[], string, TimeSpan, bool, CancellationToken, Task<(string Output, string Error)>> command)
    {
        this.Options = options;
        this.command = command;
        this.Name = $"squirix-chaos-{Guid.NewGuid():N}"[..26];
        this.Nodes = new string[options.Replicas];
        for (var i = 0; i < this.Nodes.Length; i++)
            this.Nodes[i] = $"{this.Name}-n{i}";

        this.Client = $"{this.Name}-client";
        this.ControlDirectory = Path.Join(options.Output, "control");
        this.LeaderExit = ChaosSchedule.IsLeaderExit(options.Scenario);
        this.StableAddress = string.Equals(options.Scenario, "leader-exit", StringComparison.Ordinal);
        this.DnsLoss = string.Equals(options.Scenario, "leader-dns-loss", StringComparison.Ordinal);
        this.DiskRecovery = string.Equals(options.Scenario, "disk-recovery", StringComparison.Ordinal);
        this.Plan = ChaosSchedule.Build(options.Seed, options.Replicas, options.Scenario);
        if (this.DnsLoss)
            this.ClientProbeStep = this.Plan.FindIndex(static step => string.Equals(step.Kind, "kill", StringComparison.Ordinal));
    }

    internal ChaosOptions Options { get; }

    internal Guid ClusterId { get; } = Guid.NewGuid();
    internal string TargetGroup { get; set; } = string.Empty;
    internal string Name { get; }

    internal string[] Nodes { get; }

    internal string Client { get; }

    internal string ControlDirectory { get; }

    internal List<(string Kind, int[] Nodes)> Plan { get; }

    internal List<string> Created { get; } = [];

    internal List<string> Mounted { get; } = [];

    internal byte[] SigningKey { get; } = RandomNumberGenerator.GetBytes(32);

    internal bool LeaderExit { get; }

    internal bool StableAddress { get; }

    internal bool DnsLoss { get; }

    internal bool DiskRecovery { get; }

    internal int ClientProbeStep { get; } = -1;

    internal CancellationToken Cancellation { get; set; }

    internal long Started { get; set; }

    internal bool NetworkCreated { get; set; }

    internal bool RootUser { get; set; }

    internal static bool IsCommandFailure(Exception error) =>
        error is IOException or TimeoutException or UnauthorizedAccessException or System.ComponentModel.Win32Exception;

    internal static bool IsRunning(string state) => string.Equals(state.Trim(), "true", StringComparison.Ordinal);

    internal async Task<long> WaitAsync(Func<Task<bool>> predicate, int seconds, string description, long? start = null)
    {
        var startedAt = start ?? Stopwatch.GetTimestamp();
        var budget = TimeSpan.FromSeconds(seconds);
        while (Stopwatch.GetElapsedTime(startedAt) < budget)
        {
            var ready = await predicate().ConfigureAwait(false);
            var observed = Stopwatch.GetTimestamp();
            var remaining = budget - Stopwatch.GetElapsedTime(startedAt, observed);
            if (remaining <= TimeSpan.Zero)
                break;

            if (ready)
                return observed;

            await this.SleepAsync(TimeSpan.FromMilliseconds(Math.Min(200, remaining.TotalMilliseconds))).ConfigureAwait(false);
        }

        throw new TimeoutException(description);
    }

    internal async Task RequireRunningNodesAsync(string message)
    {
        foreach (var node in this.Nodes)
        {
            if (!IsRunning(await this.InspectStateAsync(node, "Running").ConfigureAwait(false)))
                throw new IOException(message + await this.DockerAsync(["logs", node]).ConfigureAwait(false));
        }
    }

    internal Task RecordAsync(string name, JsonObject? details = null)
    {
        var record = details?.DeepClone().AsObject() ?? [];
        record["event"] = name;
        record["elapsed"] = Stopwatch.GetElapsedTime(this.Started).TotalSeconds;
        this.events.Insert(this.events.Count, record);
        var schedule = new JsonArray();
        foreach (var (kind, order) in CollectionsMarshal.AsSpan(this.Plan))
            schedule.Insert(schedule.Count, ChaosEvidence.Step(kind, order));

        var run = new JsonObject
        {
            ["seed"] = JsonNode.Parse(this.Options.Seed.ToString(CultureInfo.InvariantCulture)),
            ["cluster_id"] = this.ClusterId.ToString("D"),
            ["manifest_version"] = ChaosClusterSetup.ManifestVersion,
            ["initial_groups"] = this.Nodes.Length,
            ["replicas"] = this.Options.Replicas,
            ["scenario"] = this.Options.Scenario,
            ["schedule"] = schedule,
            ["events"] = this.events.DeepClone(),
            ["image"] = this.Options.Image,
            ["commit"] = this.Options.Commit,
            ["fault_seconds"] = this.Options.FaultSeconds,
        };
        return ToolJson.WriteAsync(Path.Join(this.Options.Output, "run.json"), run, CancellationToken.None);
    }

    internal Task SignalAsync(string name, string value) =>
        File.WriteAllTextAsync(Path.Join(this.ControlDirectory, name), value, this.Cancellation);

    internal Task SleepAsync(TimeSpan interval) => Task.Delay(interval, TimeProvider.System, this.Cancellation);

    internal string NodeDirectory(int index) => Path.Join(this.Options.Output, index.ToString(CultureInfo.InvariantCulture));

    internal string[] PrivilegedArguments(string[] arguments) => this.RootUser ? arguments : ["sudo", "-n", .. arguments];

    internal Task<string> PrivilegedAsync(string[] arguments) => this.CommandAsync(this.PrivilegedArguments(arguments));

    internal Task<string> DockerAsync(string[] arguments, bool check = true) => this.CommandAsync(["docker", .. arguments], check);

    internal Task<string> InspectStateAsync(string name, string field, bool check = true) =>
        this.DockerAsync(["inspect", "-f", $"{{{{.State.{field}}}}}", name], check);

    internal async Task<string> CommandAsync(string[] arguments, bool check = true)
    {
        var (stdout, stderr) = await this.command(arguments, this.Options.Output, TimeSpan.FromSeconds(120), check, this.Cancellation).ConfigureAwait(false);
        return stdout + stderr;
    }
}
