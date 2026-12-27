using System;
using System.IO;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Squirix.PerformanceTests.Fixtures.ProcessHosting;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;

namespace Squirix.PerformanceTests.Cluster;

internal static class DynamicWholeBalanceScenario
{
    internal static async Task RequestExpansionAsync(
        string directory,
        Guid clusterId,
        DynamicProcessNode[] founders,
        DynamicProcessNode candidate,
        CancellationToken token)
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
            ["Capacity"] = DynamicProcessScenario.Resources(8L << 30, 64L << 30, 8 * TimeSpan.TicksPerSecond, 1L << 30, 100000),
            ["Reserved"] = DynamicProcessScenario.Resources(0, 0, 0, 0, 0),
            ["PerReplica"] = DynamicProcessScenario.Resources(64L << 20, 512L << 20, 1000000, 8L << 20, 1000),
            ["DiskBytesPerSecond"] = 100000000,
            ["ReservedDiskBytesPerSecond"] = 0,
            ["ControlP99Ticks"] = 100000,
            ["ControlRequestsPerSecond"] = 1000,
        };

        var file = Path.Join(directory, "expansion.json");
        await File.WriteAllTextAsync(file + ".tmp", request.ToJsonString(), token);
        File.Move(file + ".tmp", file);
    }
}
