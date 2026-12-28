using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Net.Http;
using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.TestKit.Networking;
using Squirix.Testing.ClusterHosting.Fixtures.ProcessHosting;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.E2ETests.Cluster;

public sealed partial class ManagementProcessTests
{
    private static async Task<JsonElement> ConfigurePolicyAsync((ServerProcess Leader, string Secret) catalog, Scenario scenario, CancellationToken token)
    {
        var snapshot = await ReadAsync(catalog.Leader, catalog.Secret, token, "snapshot?consistency=confirmed");
        var topology = snapshot.GetProperty("topology");
        var cluster = topology.GetProperty("clusterId").GetGuid();
        var policy = new JsonObject
        {
            ["clusterId"] = cluster,
            ["expectedCatalogRevision"] = topology.GetProperty("catalogRevision").GetString(),
            ["expectedPolicyRevision"] = snapshot.GetProperty("placement").GetProperty("policyRevision").GetString(),
            ["maxConcurrentTransfers"] = 1,
            ["lowThresholdBasisPoints"] = 1000,
            ["highThresholdBasisPoints"] = 9000,
            ["isPaused"] = false,
            ["isObserveOnly"] = false,
            ["allowsLeaderTransfers"] = true,
            ["allowsReplicaMoves"] = scenario == Scenario.Move,
            ["allowsRangeTransfers"] = scenario == Scenario.Expand,
            ["allowsRangeSplits"] = scenario == Scenario.Expand,
            ["allowsRangeMerges"] = false,
        };
        var applied = await SubmitAsync(catalog, "placement", policy, token);
        _ = await Assert.That(applied.GetProperty("code").GetString()).IsEqualTo("applied");
        return topology;
    }

    private static async Task TransferAsync(
        (ServerProcess Leader, string Secret) catalog,
        DynamicProcessNode[] nodes,
        ICache<string> cache,
        Dictionary<string, string> keys,
        CancellationToken token)
    {
        var topology = await ConfigurePolicyAsync(catalog, Scenario.Transfer, token);
        var cluster = topology.GetProperty("clusterId").GetGuid();
        var group = topology.GetProperty("dataGroups")[0];
        var id = group.GetProperty("groupId").GetGuid();
        var key = keys[id.ToString("N")];
        var (primary, term) = await DynamicTopologyProbe.FindLeaderAsync(nodes[0].Uri, key, 1, null, token);
        var target = primary == nodes[0].Uri ? nodes[1] : nodes[0];
        var request = new JsonObject
        {
            ["clusterId"] = cluster,
            ["operationId"] = Guid.NewGuid(),
            ["groupId"] = id,
            ["expectedTerm"] = term.ToString(CultureInfo.InvariantCulture),
            ["expectedVotingConfigurationIndex"] = group.GetProperty("votingConfigurationIndex").GetString(),
            ["target"] = new JsonObject { ["nodeId"] = target.NodeId, ["incarnation"] = target.Describe()["Incarnation"]!.DeepClone() },
        };
        var reference = await ExerciseAsync(catalog, cache, keys, request, token);
        var (winner, elected) = await DynamicTopologyProbe.FindLeaderAsync(nodes[0].Uri, key, 1, primary, token, term);
        _ = await Assert.That(winner).IsEqualTo(target.Uri);
        var retry = await SubmitAsync(catalog, "leadership-transfers", request, token);
        _ = await Assert.That(retry.GetProperty("operationRef").GetString()).IsEqualTo(reference);
        var result = retry.GetProperty("operation");
        _ = await Assert.That(result.GetProperty("winnerNodeId").GetString()).IsEqualTo(target.NodeId);
        _ = await Assert.That(result.GetProperty("electionTerm").GetString()).IsEqualTo(elected.ToString(CultureInfo.InvariantCulture));
    }

    private static async Task<string> ExerciseAsync(
        (ServerProcess Leader, string Secret) catalog,
        ICache<string> cache,
        Dictionary<string, string> keys,
        JsonObject request,
        CancellationToken token)
    {
        var watch = Stopwatch.StartNew();
        var next = TimeSpan.FromSeconds(11);
        var reads = 0;
        string? reference;
        while (true)
        {
            foreach (var pair in keys)
            {
                if (!string.Equals((await cache.GetValueAsync(pair.Value, token)).Value, pair.Key, StringComparison.Ordinal))
                    throw new InvalidOperationException("A confirmed marker changed during the transfer workload.");
                reads++;
            }

            if (watch.Elapsed < next)
                continue;

            var reply = await SubmitAsync(catalog, "leadership-transfers", request, token);
            TestContext.GetRequiredCurrent().Output.WriteLine($"reads={reads} elapsed={watch.Elapsed} reply={reply}");
            if (!string.Equals(reply.GetProperty("code").GetString(), "changeRefused", StringComparison.Ordinal) || watch.Elapsed > TimeSpan.FromSeconds(40))
            {
                _ = await Assert.That(reply.GetProperty("code").GetString()).IsEqualTo("accepted");
                reference = reply.GetProperty("operationRef").GetString();
                _ = await Assert.That(reference).IsNotNullOrEmpty();
                break;
            }

            next = watch.Elapsed + TimeSpan.FromSeconds(2);
        }

        while (true)
        {
            var operation = await ReadAsync(catalog.Leader, catalog.Secret, token, "operations/" + reference + "?consistency=confirmed");
            _ = await Assert.That(operation.GetProperty("operationRef").GetString()).IsEqualTo(reference);
            if (operation.GetProperty("terminalRevision").ValueKind == JsonValueKind.String)
                return reference!;
            await Task.Delay(200, token);
        }
    }

    private static async Task<JsonElement> SubmitAsync((ServerProcess Leader, string Secret) catalog, string path, JsonObject body, CancellationToken token)
    {
        var method = string.Equals(path, "placement", StringComparison.Ordinal) || string.Equals(path, "placement/host", StringComparison.Ordinal)
            ? HttpMethod.Put
            : HttpMethod.Post;
        using var request = new HttpRequestMessage(method, new Uri(catalog.Leader.ManagementUri, "/cluster/v1/" + path))
        {
            Content = new StringContent(body.ToJsonString(), Encoding.UTF8, "application/json"),
        };
        request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", catalog.Secret);
        using var response = await catalog.Leader.HttpClient.SendAsync(request, token);
        using var document = JsonDocument.Parse(await response.Content.ReadAsStringAsync(token));
        return document.RootElement.Clone();
    }
}
