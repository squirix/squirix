using System;
using System.IO;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.TestKit.Mtls;
using Squirix.Testing.ClusterHosting.Fixtures.ProcessHosting;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;

namespace Squirix.Testing.ClusterHosting.Cluster;

/// <summary>Creates process manifests and verifies the live catalog used by recovery and measurement scenarios.</summary>
internal static class DynamicDeployment
{
    internal static ServerProcess FindProcess(ServerProcess[] processes, Uri leader)
    {
        foreach (var process in processes)
        {
            if (process.Uri == leader)
                return process;
        }

        throw new InvalidOperationException("The catalog advertised a leader outside this cluster.");
    }

    internal static async ValueTask<bool> HasLocalGroupAsync(ServerProcess process, string groupId, CancellationToken token)
    {
        await using var stream = await process.HttpClient.GetStreamAsync(new Uri(process.ManagementUri, "/health/ready/details"), token);
        using var details = await JsonDocument.ParseAsync(stream, cancellationToken: token);
        foreach (var group in details.RootElement.GetProperty("replicaGroups").EnumerateArray())
        {
            if (string.Equals(group.GetProperty("groupId").GetString(), groupId, StringComparison.Ordinal))
                return true;
        }

        return false;
    }

    internal static async Task RequestExpansionAsync(
        string directory,
        Guid clusterId,
        DynamicProcessNode[] founders,
        DynamicProcessNode candidate,
        CancellationToken token,
        string? replaceInGroup = null)
    {
        var path = Path.Join(directory, candidate.NodeId, "range-data", "cluster-join-request");
        var admission = JsonNode.Parse(await File.ReadAllBytesAsync(path, token))!.AsObject();
        _ = await Assert.That(admission["ClusterId"]!.GetValue<Guid>()).IsEqualTo(clusterId);
        _ = await Assert.That(admission["Node"]!["NodeId"]!.GetValue<string>()).IsEqualTo(candidate.NodeId);
        var voters = new JsonArray(candidate.NodeId);
        for (var i = 1; i < founders.Length; i++)
        {
            JsonNode voter = founders[i].NodeId;
            voters.Add(voter);
        }

        var request = new JsonObject
        {
            ["ClusterId"] = clusterId,
            ["OperationId"] = Guid.NewGuid(),
            ["AdmissionId"] = admission["OperationId"]!.DeepClone(),
            ["Incarnation"] = admission["Node"]!["Incarnation"]!.DeepClone(),
            ["Candidate"] = candidate.NodeId,
            ["Voters"] = voters,
            ["Host"] = candidate.NodeId,
            ["Domain"] = candidate.NodeId,
            ["ReplicaLimit"] = 64,
            ["LeaderLimit"] = 32,
            ["Capacity"] = Resources(8L << 30, 64L << 30, 8 * TimeSpan.TicksPerSecond, 1L << 30, 100000),
            ["Reserved"] = Resources(0, 0, 0, 0, 0),
            ["PerReplica"] = Resources(64L << 20, 512L << 20, 1000000, 8L << 20, 1000),
            ["DiskBytesPerSecond"] = 100000000,
            ["ReservedDiskBytesPerSecond"] = 0,
            ["ControlP99Ticks"] = 100000,
            ["ControlRequestsPerSecond"] = 1000,
        };
        if (replaceInGroup != null)
        {
            request["Replacement"] = new JsonObject
            {
                ["OperationId"] = Guid.NewGuid(),
                ["GroupId"] = Guid.ParseExact(replaceInGroup, "N"),
                ["ReplacedNodeId"] = founders[^1].NodeId,
            };
        }

        var file = Path.Join(directory, "expansion.json");
        await File.WriteAllTextAsync(file + ".tmp", request.ToJsonString(), token);
        File.Move(file + ".tmp", file);
    }

    internal static async Task VerifyMetadataGroupsAsync(ServerProcess[] processes, CancellationToken token)
    {
        // Fresh RF5 bootstrap promotes both data members from the input manifest to catalog voters.
        var voters = processes.Length == 5 ? 5 : 3;
        for (var index = 0; index < processes.Length; index++)
        {
            var process = processes[index];
            var hasMetadata = await HasLocalGroupAsync(process, "cluster-catalog", token);
            _ = await Assert.That(hasMetadata).IsEqualTo(index < voters).Because($"Founder {process.Uri} must match the {voters}-voter catalog");
        }
    }

    internal static async Task WriteGenesisAsync((string Directory, string Path, Guid Cluster) deployment, DynamicProcessNode[] nodes, CancellationToken token)
    {
        var voters = new JsonArray();
        var replicas = new JsonArray();
        var hosts = new JsonArray();
        for (var i = 0; i < nodes.Length; i++)
        {
            JsonNode member = nodes[i].Describe();

            // The process fixture models separate domains and deterministic resource envelopes.
            JsonNode host = new JsonObject
            {
                ["NodeId"] = nodes[i].NodeId,
                ["Incarnation"] = member["Incarnation"]!.DeepClone(),
                ["Host"] = nodes[i].NodeId,
                ["Domain"] = nodes[i].NodeId,
                ["Eligible"] = true,
                ["ReplicaLimit"] = 64,
                ["LeaderLimit"] = 32,
                ["Capacity"] = Resources(8L << 30, 64L << 30, 8 * TimeSpan.TicksPerSecond, 1L << 30, 100000),
                ["Reserved"] = Resources(0, 0, 0, 0, 0),
                ["PerReplica"] = Resources(64L << 20, 512L << 20, 1000000, 8L << 20, 1000),
            };
            hosts.Add(host);
            (i < 3 ? voters : replicas).Add(member);
        }

        var genesis = new JsonObject
        {
            ["Version"] = 2,
            ["ClusterId"] = deployment.Cluster,
            ["Voters"] = voters,
            ["InitialGroups"] = nodes.Length,
            ["PlacementBudget"] = new JsonObject
            {
                ["Version"] = 1,
                ["ReplicaCount"] = nodes.Length,
                ["GroupLimit"] = 256,
                ["MinimumDomains"] = nodes.Length,
                ["MinimumSurvivors"] = (nodes.Length / 2) + 1,
                ["Hosts"] = hosts,
            },
        };
        if (replicas.Count > 0)
            genesis["DataMembers"] = replicas;

        await File.WriteAllTextAsync(deployment.Path, genesis.ToJsonString(), token);
        await File.WriteAllTextAsync(Path.Join(deployment.Directory, "ca.pem"), SharedClusterCertificates.ClusterAuthority.ExportCertificatePem(), token);
        foreach (var node in nodes)
            await File.WriteAllBytesAsync(Path.Join(deployment.Directory, node.NodeId + ".pfx"), SharedClusterCertificates.GetNodePfx(node.NodeId), token);
    }

    private static JsonObject Resources(long memory, long disk, long cpu, long network, long flush) => new()
    {
        ["Memory"] = memory,
        ["Disk"] = disk,
        ["Cpu"] = cpu,
        ["Network"] = network,
        ["Flush"] = flush,
    };
}
