using System;
using System.Diagnostics;
using System.Net.Http;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.TestKit;
using Squirix.Testing.ClusterHosting.Fixtures.ProcessHosting;
using TUnit.Core;

namespace Squirix.Testing.ClusterHosting.Cluster;

/// <summary>Waits for a specific leader to report a caught-up copy. Other voters only supply timeout diagnostics.</summary>
internal sealed class DynamicCopyProbe
{
    private readonly StringBuilder _history = new();
    private readonly long _started = Stopwatch.GetTimestamp();
    private int _attempts;
    private int _changes;
    private string? _last;

    internal static (bool Current, string Status) Inspect(JsonElement details, string groupId, string nodeId)
    {
        foreach (var group in details.GetProperty("replicaGroups").EnumerateArray())
        {
            if (!string.Equals(group.GetProperty("groupId").GetString(), groupId, StringComparison.Ordinal))
                continue;

            var copies = group.GetProperty("copies");
            foreach (var copy in copies.EnumerateArray())
            {
                if (!string.Equals(copy.GetProperty("nodeId").GetString(), nodeId, StringComparison.Ordinal))
                    continue;

                var state = copy.GetProperty("state").GetString();
                var lag = copy.GetProperty("lagEntries").GetUInt64();
                return (string.Equals(state, "ready", StringComparison.Ordinal) && lag == 0, $"state={state} lagEntries={lag}");
            }

            return (false, $"peer absent, copies={copies.GetArrayLength()}");
        }

        return (false, "group absent");
    }

    internal static async Task WaitAsync((ServerProcess Leader, string Group, string Peer) follower, ServerProcess[] observers, CancellationToken token)
    {
        var probe = new DynamicCopyProbe();
        try
        {
            await follower.WaitUntilValueAsync(probe.CheckAsync, TimeSpan.FromSeconds(25), token);
        }
        catch (TimeoutException)
        {
            TestContext.GetRequiredCurrent().Output.WriteLine(
                $"Copy timeout: leader={follower.Leader.Uri} group={follower.Group} peer={follower.Peer} attempts={probe._attempts} changes={probe._changes} last={probe._last}{probe._history}");
            using var budget = CancellationTokenSource.CreateLinkedTokenSource(token);
            budget.CancelAfter(TimeSpan.FromSeconds(2));
            ServerProcess[] nodes = [follower.Leader, .. observers];
            var snapshots = new Task<string>[nodes.Length];
            for (var i = 0; i < nodes.Length; i++)
                snapshots[i] = DescribeAsync(nodes[i], follower.Group, budget.Token);

            Task completed = Task.WhenAll(snapshots);
            await completed.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            for (var i = 0; i < nodes.Length; i++)
            {
                var snapshot = snapshots[i];
                var details = snapshot.IsCompletedSuccessfully ? await snapshot : snapshot.Exception?.GetBaseException().Message ?? "metrics timed out";
                TestContext.GetRequiredCurrent().Output.WriteLine($"Copy timeout at {nodes[i].Uri}: {details}");
            }

            throw;
        }
    }

    private static async Task<string> DescribeAsync(ServerProcess node, string group, CancellationToken token)
    {
        // Refresh the node's local replication gauges even if readiness returns HTTP 503.
        using var health = await node.HttpClient.GetAsync(new Uri(node.ManagementUri, "/health/ready"), token);
        var metrics = await node.HttpClient.GetStringAsync(new Uri(node.ManagementUri, "/metrics"), token);
        var label = "group=\"" + group + "\"";
        var report = new StringBuilder($"HTTP {health.StatusCode:D}");
        foreach (var line in metrics.AsSpan().EnumerateLines())
        {
            if (line.StartsWith("squirix_replication_") && line.Contains(label, StringComparison.Ordinal))
                _ = report.AppendLine().Append(line);
        }

        return report.ToString();
    }

    private async ValueTask<bool> CheckAsync((ServerProcess Leader, string Group, string Peer) state, CancellationToken token)
    {
        _attempts++;
        try
        {
            using var response = await state.Leader.HttpClient.GetAsync(new Uri(state.Leader.ManagementUri, "/health/ready/details"), token);
            await using var stream = await response.Content.ReadAsStreamAsync(token);
            using var details = await JsonDocument.ParseAsync(stream, cancellationToken: token);
            var (current, status) = Inspect(details.RootElement, state.Group, state.Peer);
            if (!current)
                Record($"HTTP {response.StatusCode:D} {status}");

            return current;
        }
        catch (HttpRequestException error)
        {
            Record($"{error.HttpRequestError}: {error.Message}");
            return false;
        }
    }

    private void Record(string status)
    {
        if (string.Equals(_last, status, StringComparison.Ordinal))
            return;

        _last = status;
        if (++_changes <= 12)
            _ = _history.AppendLine().Append(Stopwatch.GetElapsedTime(_started)).Append(' ').Append(status);
    }
}
