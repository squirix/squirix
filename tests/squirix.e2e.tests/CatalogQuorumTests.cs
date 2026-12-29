using System;
using System.Diagnostics;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Client;
using Squirix.Clustering;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Networking;
using Squirix.Testing.ClusterHosting.Cluster;
using Squirix.Testing.ClusterHosting.Fixtures.ProcessHosting;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.E2ETests;

/// <summary>Exercises catalog elections on independent server processes.</summary>
[NotInParallel]
public sealed class CatalogQuorumTests
{
    /// <summary>Three RF5 survivors must elect a new catalog leader and commit a placement change.</summary>
    /// <param name="stopSecondVoter">Stop another catalog voter or the last founder as a control.</param>
    /// <param name="token">Cancels the cluster lifetime.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    [Timeout(90_000)]
    public async Task Rf5SurvivesLeaderAndPeerLoss(bool stopSecondVoter, CancellationToken token)
    {
        using var root = new TempDirectory("catalog-quorum");
        var credentials = TestJwtHelper.CreateRandomCredentials();
        using var a = new DynamicProcessNode("a") { Management = credentials };
        using var b = new DynamicProcessNode("b") { Management = credentials };
        using var c = new DynamicProcessNode("c") { Management = credentials };
        using var d = new DynamicProcessNode("d") { Management = credentials };
        using var e = new DynamicProcessNode("e") { Management = credentials };
        DynamicProcessNode[] nodes = [a, b, c, d, e];
        var id = Guid.NewGuid();
        var path = Path.Join(root, "genesis.json");
        await DynamicDeployment.WriteGenesisAsync((root, path, id), nodes, token);
        var starts = new Task<ServerProcess>[nodes.Length];
        for (var i = 0; i < nodes.Length; i++)
            starts[i] = nodes[i].StartAsync(root, id, path, nodes.Length, token);

        try
        {
            var processes = await DynamicProcessNode.AwaitClusterStartupAsync(id, nodes, starts);
            var jwt = ConnectionAuthenticationTests.CreateToken(credentials, TimeSpan.FromMinutes(5), "squirix.cluster.manage");
            var options = new SquirixClientOptions { BearerTokenProvider = _ => ValueTask.FromResult(jwt) };
            foreach (var node in nodes)
                options.Endpoints.Add(node.Uri);

            await using var client = await SquirixClient.ConnectAsync(options, DynamicProcessTls.CreateClientOptions(), token);
            var before = await ConfirmAsync(client, id, "before stopping any process", token);
            _ = await Assert.That(before.DataGroups[0].VoterIds.Length).IsEqualTo(5);
            var leader = before.ReportingNodeId;
            var voters = before.MetadataGroup.VoterIds;
            var peer = stopSecondVoter ? Other(leader, voters[0], voters[1]) : Other(leader, nodes[^1].NodeId, nodes[^2].NodeId);
            var remaining = new SquirixClientOptions { BearerTokenProvider = _ => ValueTask.FromResult(jwt) };
            for (var i = 0; i < nodes.Length; i++)
            {
                if (!string.Equals(nodes[i].NodeId, leader, StringComparison.Ordinal) && !string.Equals(nodes[i].NodeId, peer, StringComparison.Ordinal))
                    remaining.Endpoints.Add(nodes[i].Uri);
            }

            _ = await Assert.That(remaining.Endpoints.Count).IsEqualTo(3);
            await Task.WhenAll(StopAsync(leader), StopAsync(peer));
            await using var survivors = await SquirixClient.ConnectAsync(remaining, DynamicProcessTls.CreateClientOptions(), token);
            var after = await ConfirmAsync(survivors, id, $"after stopping leader {leader} and node {peer}, original catalog voters [{string.Join(", ", voters)}]", token);
            _ = await Assert.That(after.MetadataGroup.LocalReplica!.CurrentTerm).IsGreaterThan(before.MetadataGroup.LocalReplica!.CurrentTerm);
            var change = await survivors.Cluster.PauseRebalancingAsync(token);
            _ = await Assert.That(change.Code).IsEqualTo(CommandCode.Applied);

            Task StopAsync(string nodeId)
            {
                var index = Array.FindIndex(nodes, node => string.Equals(node.NodeId, nodeId, StringComparison.Ordinal));
                return processes[index].StopAsync(token);
            }
        }
        finally
        {
            await DynamicProcessNode.DisposeStartedAsync(starts);
        }
    }

    private static string Other(string leader, string first, string second) =>
        string.Equals(first, leader, StringComparison.Ordinal) ? second : first;

    private static async Task<ConfirmedTopology> ConfirmAsync(ISquirixClient client, Guid id, string phase, CancellationToken token)
    {
        var started = Stopwatch.GetTimestamp();
        ReadStatus status;
        do
        {
            var read = await client.Cluster.GetConfirmedTopologyAsync(id, token);
            if (read.IsSuccess)
            {
                var topology = read.Topology;
                _ = await Assert.That(topology.MetadataGroup.LocalReplica!.ConfirmedLeaderId).IsEqualTo(topology.ReportingNodeId);
                return topology;
            }

            status = read.Status;
            _ = await Assert.That(status is ReadStatus.NotCatalogLeader or ReadStatus.CatalogNotReady or ReadStatus.QuorumUnavailable).IsTrue();
            await Task.Delay(TimeSpan.FromMilliseconds(250), TimeProvider.System, token);
        }
        while (Stopwatch.GetElapsedTime(started) < TimeSpan.FromSeconds(20));

        throw new InvalidOperationException($"No quorum-confirmed catalog leader within 20 seconds {phase}. Last read returned {status}.");
    }
}
