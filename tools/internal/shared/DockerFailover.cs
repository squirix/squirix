using System;
using System.Buffers.Text;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Net.Http;
using System.Net.Http.Headers;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;

namespace Squirix.Tools;

/// <summary>Verifies failover in the isolated Docker Compose sample.</summary>
internal sealed class DockerFailover
{
    private const string GroupId = "groupId";
    private const string CatalogGroup = "cluster-catalog";
    private const string Copies = "copies";
    private const int ManagementPort = 5002;
    private static readonly string[] Nodes = ["a", "b", "c"];
    private readonly string root;
    private readonly string project;
    private readonly string output;
    private readonly Func<string[], string, TimeSpan, bool, CancellationToken, Task<(string Output, string Error)>> command;
    private readonly string[] compose;

    /// <summary>Initializes a new instance of the <see cref="DockerFailover"/> class.</summary>
    /// <param name="root">The repository checkout.</param>
    /// <param name="project">The unique Compose project ID.</param>
    /// <param name="output">The folder receiving configuration and evidence.</param>
    /// <param name="command">A runner for short-lived Docker CLI commands.</param>
    internal DockerFailover(string root, string project, string output, Func<string[], string, TimeSpan, bool, CancellationToken, Task<(string Output, string Error)>> command)
    {
        this.root = root;
        this.project = project;
        this.output = output;
        this.command = command;
        this.compose = ["docker", "compose", "-p", project, "-f", Path.Join(output, "compose.json")];
    }

    internal static bool ClusterReady(JsonObject states)
    {
        var groups = new HashSet<string>(StringComparer.Ordinal);
        foreach (var (_, group) in Leaders(states))
        {
            var id = group[GroupId]?.GetValue<string>();
            if (string.IsNullOrEmpty(id) || !groups.Add(id) || group[Copies]!.AsArray().Count != Nodes.Length - 1 || !Ready(group, false))
                return false;
        }

        return groups.Contains(CatalogGroup) && groups.Count == Nodes.Length + 1;
    }

    internal static (string Node, JsonNode Group) SelectVictim(JsonObject before, string entryHost)
    {
        foreach (var (node, group) in Leaders(before))
        {
            if (!string.Equals(group[GroupId]!.GetValue<string>(), CatalogGroup, StringComparison.Ordinal)
                && !string.Equals($"squirix-node-{node}", entryHost, StringComparison.Ordinal)
                && group["retainedEntries"]!.GetValue<long>() > 1 && group[Copies]!.AsArray().Count == 2 && Ready(group, true))
                return (node, group);
        }

        throw new IOException("No eligible leader with replicated data and two caught-up followers outside the client entry node.");
    }

    /// <summary>Runs the demo and removes all resources in its Compose project on exit.</summary>
    /// <param name="cancellationToken">Cancels the demonstration.</param>
    /// <returns>A task that completes when the demonstration and cleanup finish.</returns>
    /// <exception cref="IOException">The demo configuration refers to a volume outside its Compose project.</exception>
    internal async Task RunAsync(CancellationToken cancellationToken)
    {
        var raw = await this.CommandAsync(
            ["docker", "compose", "-p", this.project, "-f", "docker/docker-compose.yml", "-f", "docker/docker-compose.client.yml", "config", "--format", "json"],
            30,
            cancellationToken).ConfigureAwait(false);
        var config = JsonNode.Parse(raw)!;
        var services = config["services"]!;
        var endpoints = services["client"]!["environment"]!["SQUIRIX_CLIENT_ENDPOINTS"]!.GetValue<string>();
        var separator = endpoints.IndexOf(';', StringComparison.Ordinal);
        var entryHost = new Uri(separator < 0 ? endpoints : endpoints[..separator]).Host;
        foreach (var node in Nodes)
        {
            var service = services[$"node-{node}"]!.AsObject();
            _ = service.Remove("container_name");
            service["ports"] = new JsonArray(new JsonObject
            {
                ["target"] = ManagementPort,
                ["published"] = "0",
                ["host_ip"] = "127.0.0.1",
                ["protocol"] = "tcp",
            });
            service["networks"]!["squirix-net"] = new JsonObject { ["aliases"] = new JsonArray($"squirix-node-{node}") };
        }

        foreach (var (_, volume) in config["volumes"]?.AsObject() ?? [])
        {
            if (volume?["external"]?.GetValue<bool>() == true || volume?["name"]?.GetValue<string>().StartsWith($"{this.project}_", StringComparison.Ordinal) != true)
                throw OutsideProject("volumes");
        }

        await this.WriteJsonAsync("compose", config, cancellationToken).ConfigureAwait(false);
        await PrintAsync($"Disposable project: {this.project}", cancellationToken).ConfigureAwait(false);
        await PrintAsync($"Evidence: {this.output}", cancellationToken).ConfigureAwait(false);
        try
        {
            await this.ComposeAsync(["build"], 900, cancellationToken).ConfigureAwait(false);
            await this.ComposeAsync(["up", "-d", "node-a", "node-b", "node-c"], 120, cancellationToken).ConfigureAwait(false);
            var ports = new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase);
            foreach (var node in Nodes)
            {
                var address = await this.CommandAsync(
                    [.. this.compose, "port", $"node-{node}", ManagementPort.ToString(CultureInfo.InvariantCulture)],
                    30,
                    cancellationToken).ConfigureAwait(false);
                ports.Add(node, int.Parse(address.AsSpan()[(address.AsSpan().LastIndexOf(':') + 1)..].Trim(), CultureInfo.InvariantCulture));
            }

            // Only loopback management probes use the self-signed development certificate.
            using var handler = CreateManagementHandler();
            using var http = new HttpClient(handler, false) { Timeout = TimeSpan.FromSeconds(3) };
            http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", DevelopmentToken());
            await WaitUntilAsync(
                async () =>
                {
                    var snapshots = await this.SnapshotAsync(http, ports, "ready", cancellationToken).ConfigureAwait(false);
                    return ClusterReady(snapshots);
                },
                TimeSpan.FromSeconds(120),
                "The catalog and three data groups did not become ready",
                cancellationToken).ConfigureAwait(false);
            await this.ExerciseAsync(http, ports, entryHost, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            try
            {
                var log = Path.Join(this.output, "server.log");
                try
                {
                    var (stdout, stderr) = await this.command(
                        [.. this.compose, "logs", "--no-color"],
                        this.root,
                        TimeSpan.FromSeconds(15),
                        false,
                        CancellationToken.None).ConfigureAwait(false);
                    await File.WriteAllTextAsync(log, stdout + stderr, CancellationToken.None).ConfigureAwait(false);
                }
                catch (TimeoutException)
                {
                    const string message = "Server log collection exceeded 15s; proceeding to cleanup.";
                    await PrintAsync(message, CancellationToken.None).ConfigureAwait(false);
                    await File.WriteAllTextAsync(log, message, CancellationToken.None).ConfigureAwait(false);
                }
            }
            finally
            {
                await this.ComposeAsync(["down", "--volumes", "--remove-orphans"], 120, CancellationToken.None).ConfigureAwait(false);
            }
        }
    }

    private static async Task WaitUntilAsync(Func<Task<bool>> condition, TimeSpan limit, string description, CancellationToken cancellationToken)
    {
        var clock = Stopwatch.StartNew();
        while (clock.Elapsed < limit)
        {
            cancellationToken.ThrowIfCancellationRequested();
            try
            {
                if (await condition().ConfigureAwait(false))
                    return;
            }
            catch (HttpRequestException)
            {
                // A local node can be temporarily unavailable while it starts or elects a leader.
            }
            catch (TaskCanceledException) when (!cancellationToken.IsCancellationRequested)
            {
                // The HTTP attempt timed out; the overall readiness deadline still applies.
            }

            await Task.Delay(TimeSpan.FromSeconds(1), TimeProvider.System, cancellationToken).ConfigureAwait(false);
        }

        throw new TimeoutException(description);
    }

    private static IEnumerable<(string Node, JsonNode Group)> Leaders(JsonObject states)
    {
        foreach (var (node, state) in states)
            foreach (var group in state?["replicaGroups"]?.AsArray() ?? [])
            {
                if (group?[Copies]?.AsArray().Count > 0)
                    yield return (node, group);
            }
    }

    private static bool Ready(JsonNode group, bool requireNoLag)
    {
        foreach (var copy in group[Copies]!.AsArray())
        {
            if (!string.Equals(copy?["state"]?.GetValue<string>(), "ready", StringComparison.Ordinal)
                || (requireNoLag && copy?["lagEntries"]?.GetValue<long>() != 0))
                return false;
        }

        return true;
    }

    private static bool HasReplacement(JsonObject states, Dictionary<string, int> survivors, string groupId)
    {
        JsonNode? candidate = null;
        foreach (var (_, group) in Leaders(states))
        {
            if (!string.Equals(group[GroupId]!.GetValue<string>(), groupId, StringComparison.Ordinal))
                continue;

            if (candidate != null)
                return false;

            candidate = group;
        }

        foreach (var copy in candidate?[Copies]?.AsArray() ?? [])
        {
            var node = copy?["nodeId"]?.GetValue<string>();
            if (node != null && survivors.ContainsKey(node) && string.Equals(copy?["state"]?.GetValue<string>(), "ready", StringComparison.Ordinal))
                return true;
        }

        return false;
    }

    private static string DevelopmentToken()
    {
        var expiry = TimeProvider.System.GetUtcNow().AddMinutes(10).ToUnixTimeSeconds();
        var payload = new JsonObject { ["iss"] = "https://squirix.docker.dev", ["aud"] = "squirix", ["sub"] = "failover-demo", ["exp"] = expiry };
        var unsigned = Base64Url.EncodeToString("""{"alg":"HS256","typ":"JWT"}"""u8)
            + "." + Base64Url.EncodeToString(Encoding.UTF8.GetBytes(payload.ToJsonString()));
        var key = Convert.FromBase64String("ZGV2LXNxdWlyaXgtZG9ja2VyLWp3dC1rZXkhISEhISE=");
        return unsigned + "." + Base64Url.EncodeToString(HMACSHA256.HashData(key, Encoding.UTF8.GetBytes(unsigned)));
    }

    private static Task PrintAsync(string content, CancellationToken cancellationToken) =>
        Console.Out.WriteLineAsync(content.AsMemory(), cancellationToken);

    private static IOException OutsideProject(string resource) => new($"Refusing to use {resource} outside the disposable demo project.");

    private static HttpClientHandler CreateManagementHandler()
    {
        return new HttpClientHandler
        {
            AllowAutoRedirect = false,
#pragma warning disable MA0039 // Only isolated Compose management probes on loopback accept the self-signed development certificate.
            ServerCertificateCustomValidationCallback = static (request, _, _, _) => request.RequestUri?.IsLoopback == true,
#pragma warning restore MA0039
        };
    }

    private async Task ExerciseAsync(HttpClient http, Dictionary<string, int> ports, string entryHost, CancellationToken cancellationToken)
    {
        var start = ToolCommand.StartInfo([.. this.compose, "run", "--rm", "--no-deps", "-T", "client", "--failover"], this.root);
        start.RedirectStandardInput = true;
        using var process = new Process { StartInfo = start };
        if (!process.Start())
            throw new IOException("Could not start the failover client.");

        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        deadline.CancelAfter(TimeSpan.FromSeconds(180));
        var token = deadline.Token;
        var channel = Channel.CreateUnbounded<string>();
        var log = new StreamWriter(Path.Join(this.output, "client.log"));
        await using var logScope = log.ConfigureAwait(false);
        var sink = TextWriter.Synchronized(log);
        var completion = CompleteAsync();
        try
        {
            _ = await ReadMarkerAsync("READY:").ConfigureAwait(false);
            var before = await this.SnapshotAsync(http, ports, "before", token).ConfigureAwait(false);
            var (node, victimGroup) = SelectVictim(before, entryHost);
            var groupId = victimGroup[GroupId]!.GetValue<string>();
            var container = await this.ContainerIdAsync(node, token).ConfigureAwait(false);
            await PrintAsync($"KILL: node {node.ToUpperInvariant()}, leader of group {groupId}", token).ConfigureAwait(false);
            await RunKillAsync(container).ConfigureAwait(false);
            var survivors = new Dictionary<string, int>(ports, StringComparer.OrdinalIgnoreCase);
            _ = survivors.Remove(node);
            await WaitUntilAsync(
                async () => HasReplacement(await this.SnapshotAsync(http, survivors, null, token).ConfigureAwait(false), survivors, groupId),
                TimeSpan.FromSeconds(180),
                $"No surviving leader with a ready follower for group {groupId}",
                token).ConfigureAwait(false);
            await process.StandardInput.WriteLineAsync("continue".AsMemory(), token).ConfigureAwait(false);
            await process.StandardInput.FlushAsync(token).ConfigureAwait(false);
            var result = await ReadMarkerAsync("PASS:").ConfigureAwait(false);
            await ToolCommand.WaitAsync(process, TimeSpan.FromSeconds(60), cancellationToken).ConfigureAwait(false);
            if (process.ExitCode != 0)
                throw new IOException("Client failed after its final operations.");

            var after = await this.SnapshotAsync(http, survivors, "after", cancellationToken).ConfigureAwait(false);
            string? elected = null;
            foreach (var (other, group) in Leaders(after))
            {
                if (string.Equals(group[GroupId]!.GetValue<string>(), groupId, StringComparison.Ordinal))
                {
                    if (elected != null)
                        throw new IOException("Expected exactly one surviving leader for the affected group.");

                    elected = other.ToUpperInvariant();
                }
            }

            if (elected == null)
                throw new IOException("Expected exactly one surviving leader for the affected group.");

            await this.WriteJsonAsync(
                "result",
                new JsonObject { ["project"] = this.project, ["killedNode"] = node.ToUpperInvariant(), ["group"] = groupId, ["newLeader"] = elected, ["clientResult"] = result },
                cancellationToken).ConfigureAwait(false);
            await PrintAsync($"VERIFIED: group {groupId} moved from {node.ToUpperInvariant()} to {elected}", cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            await ToolCommand.StopAsync(process).ConfigureAwait(false);
            await completion.ConfigureAwait(false);
        }

        async Task RunKillAsync(string container)
        {
            _ = await this.CommandAsync(["docker", "kill", "--signal", "KILL", container], 30, token).ConfigureAwait(false);
        }

        async Task PumpAsync(StreamReader reader)
        {
            while (await reader.ReadLineAsync(CancellationToken.None).ConfigureAwait(false) is { } line)
            {
                await PrintAsync(line, CancellationToken.None).ConfigureAwait(false);
                await sink.WriteLineAsync(line.AsMemory(), CancellationToken.None).ConfigureAwait(false);
                _ = channel.Writer.TryWrite(line);
            }
        }

        async Task CompleteAsync()
        {
            try
            {
                await Task.WhenAll(PumpAsync(process.StandardOutput), PumpAsync(process.StandardError)).ConfigureAwait(false);
            }
            finally
            {
                _ = channel.Writer.TryComplete();
            }
        }

        async Task<string> ReadMarkerAsync(string marker)
        {
            while (await channel.Reader.WaitToReadAsync(token).ConfigureAwait(false))
                while (channel.Reader.TryRead(out var line))
                {
                    if (line.StartsWith(marker, StringComparison.Ordinal))
                        return line.Trim();
                }

            throw new IOException("Client exited before completing the demonstration.");
        }
    }

    private async Task<JsonObject> SnapshotAsync(HttpClient http, Dictionary<string, int> ports, string? label, CancellationToken cancellationToken)
    {
        var states = new JsonObject();
        foreach (var (node, port) in ports)
        {
            var uri = new Uri(string.Create(CultureInfo.InvariantCulture, $"https://127.0.0.1:{port}/health/ready/details"));
            var body = await http.GetStringAsync(uri, cancellationToken).ConfigureAwait(false);
            states[node] = JsonNode.Parse(body);
        }

        if (label != null)
            await this.WriteJsonAsync(label, states, cancellationToken).ConfigureAwait(false);

        return states;
    }

    private async Task<string> ContainerIdAsync(string node, CancellationToken cancellationToken)
    {
        var identifier = (await this.CommandAsync([.. this.compose, "ps", "--all", "-q", $"node-{node}"], 30, cancellationToken).ConfigureAwait(false)).Trim();
        if (identifier.Length == 0 || identifier.Contains('\n', StringComparison.Ordinal))
            throw new IOException($"Expected exactly one container for node {node}.");

        var inspected = JsonNode.Parse(await this.CommandAsync(["docker", "inspect", identifier], 30, cancellationToken).ConfigureAwait(false));
        var owner = inspected?[0]?["Config"]?["Labels"]?["com.docker.compose.project"]?.GetValue<string>();
        return string.Equals(owner, this.project, StringComparison.Ordinal) ? identifier : throw OutsideProject("containers");
    }

    private async Task ComposeAsync(string[] arguments, int seconds, CancellationToken cancellationToken)
    {
        var (stdout, stderr) = await this.command([.. this.compose, .. arguments], this.root, TimeSpan.FromSeconds(seconds), true, cancellationToken).ConfigureAwait(false);
        await Console.Out.WriteAsync(stdout.AsMemory(), cancellationToken).ConfigureAwait(false);
        await Console.Error.WriteAsync(stderr.AsMemory(), cancellationToken).ConfigureAwait(false);
    }

    private async Task<string> CommandAsync(string[] arguments, int seconds, CancellationToken cancellationToken)
    {
        var (stdout, _) = await this.command(arguments, this.root, TimeSpan.FromSeconds(seconds), true, cancellationToken).ConfigureAwait(false);
        return stdout;
    }

    private Task WriteJsonAsync(string label, JsonNode content, CancellationToken cancellationToken) =>
        ToolJson.WriteAsync(Path.Join(this.output, $"{label}.json"), content, cancellationToken);
}
