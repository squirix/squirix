#!/usr/bin/env dotnet
#:property TargetFramework=net10.0
#:property PublishAot=false
#:property UseAppHost=false
#:property ImplicitUsings=disable
#:include shared/DockerFailover.cs
#:include shared/ToolCommand.cs
#:include shared/ToolJson.cs

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Tools;

if (args.Length == 1 && string.Equals(args[0], "--control-child", StringComparison.Ordinal))
{
    await Task.Delay(Timeout.InfiniteTimeSpan, TimeProvider.System, CancellationToken.None).ConfigureAwait(false);
    return 0;
}

var scratch = Directory.CreateTempSubdirectory("squirix-docker-failover-controls-");
try
{
    var started = Stopwatch.GetTimestamp();
    var ownAssembly = Path.Join(AppContext.BaseDirectory, "test-docker-failover.dll");
    var bounded = false;
    try
    {
        _ = await ToolCommand.RunAsync(
            ["dotnet", ownAssembly, "--control-child"],
            scratch.FullName,
            TimeSpan.FromMilliseconds(100),
            true,
            CancellationToken.None).ConfigureAwait(false);
    }
    catch (TimeoutException error) when (error.InnerException is OperationCanceledException)
    {
        bounded = Stopwatch.GetElapsedTime(started) < TimeSpan.FromSeconds(5);
    }

    Check(bounded, "A Docker command timeout must promptly stop an owned process.");
    CheckDynamicGroups();
    await CheckCleanupAsync(scratch.FullName, false).ConfigureAwait(false);
    await CheckCleanupAsync(scratch.FullName, true).ConfigureAwait(false);
    await Console.Out.WriteLineAsync("Docker failover controls passed.".AsMemory(), CancellationToken.None).ConfigureAwait(false);
    return 0;
}
finally
{
    scratch.Delete(true);
}

static void CheckDynamicGroups()
{
    var leaders = new JsonArray();
    var states = new JsonObject { ["b"] = new JsonObject { ["replicaGroups"] = leaders } };
    foreach (var id in new[] { "cluster-catalog", "first", "second", "third" })
    {
        var group = JsonNode.Parse("""{"retainedEntries":5,"copies":[{"state":"ready","lagEntries":0},{"state":"ready","lagEntries":0}]}""")!;
        group["groupId"] = id;
        leaders.Add(group);
    }

    Check(DockerFailover.ClusterReady(states), "The catalog and all three data groups must be recognized.");
    var (_, victim) = DockerFailover.SelectVictim(states, "squirix-node-a");
    Check(ReferenceEquals(victim, leaders[1]), "Catalog entries must never be treated as replicated client writes.");
    leaders[3]!["copies"]![1]!["state"] = "recovering";
    Check(!DockerFailover.ClusterReady(states), "A recovering copy must block readiness.");
    leaders.RemoveAt(3);
    Check(!DockerFailover.ClusterReady(states), "The catalog cannot replace a missing data group.");
    leaders.Add(leaders[1]!.DeepClone());
    Check(!DockerFailover.ClusterReady(states), "Two leaders of one group cannot stand in for two data groups.");
}

static async Task CheckCleanupAsync(string root, bool logTimeout)
{
    var output = Directory.CreateDirectory(Path.Join(root, logTimeout ? "log-timeout" : "logs-written")).FullName;
    var buildError = new TimeoutException("Build stalled");
    var calls = new List<string>();
    var failover = new DockerFailover(root, "squirix-failover-test", output, CommandAsync);
    var preserved = false;
    try
    {
        await failover.RunAsync(CancellationToken.None).ConfigureAwait(false);
    }
    catch (TimeoutException error)
    {
        preserved = ReferenceEquals(error, buildError);
    }

    var log = await File.ReadAllTextAsync(Path.Join(output, "server.log"), CancellationToken.None).ConfigureAwait(false);
    Check(
        preserved && calls.Count == 4 && string.Equals(calls[3], "down", StringComparison.Ordinal)
        && log.Contains(logTimeout ? "proceeding to cleanup" : "server logs", StringComparison.Ordinal),
        "A build timeout must still collect logs and remove the disposable project once.");

    Task<(string Output, string Error)> CommandAsync(string[] arguments, string directory, TimeSpan timeout, bool check, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        Check(string.Equals(directory, root, StringComparison.Ordinal), "Docker commands run in the checkout.");
        var command = arguments[6];
        if (arguments.AsSpan().Contains("config"))
            command = "config";

        calls.Add(command);
        switch (command)
        {
            case "config":
                const string config = """{"services":{"node-a":{"networks":{"squirix-net":{}}},"node-b":{"networks":{"squirix-net":{}}},"node-c":{"networks":{"squirix-net":{}}},"client":{"environment":{"SQUIRIX_CLIENT_ENDPOINTS":"https://squirix-node-a:5000"}}}}""";
                return Task.FromResult((config, string.Empty));
            case "build":
                Check(timeout == TimeSpan.FromSeconds(900) && check, "Compose build must run under its build timeout.");
                throw buildError;
            case "logs":
                Check(timeout == TimeSpan.FromSeconds(15) && !check, "Server log collection must be time-bounded.");
                if (logTimeout)
                    throw new TimeoutException("Server logs stalled");

                return Task.FromResult(("server logs", string.Empty));
            case "down":
                Check(
                    timeout == TimeSpan.FromSeconds(120) && arguments.AsSpan(7).SequenceEqual(["--volumes", "--remove-orphans"]),
                    "Cleanup must remove exactly the disposable Compose project and its volumes.");
                return Task.FromResult((string.Empty, string.Empty));
            default:
                throw new InvalidOperationException($"Unexpected command: {command}.");
        }
    }
}

static void Check(bool condition, string message)
{
    if (!condition)
        throw new InvalidOperationException(message);
}
