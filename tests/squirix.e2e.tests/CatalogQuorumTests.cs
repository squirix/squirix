using System;
using System.Diagnostics;
using System.IO;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Client;
using Squirix.Clustering;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Mtls;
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
    /// <param name="stopLeader">Include the leader in the failed pair.</param>
    /// <param name="stopSecondVoter">Select a peer from the first two voters or the last two founders.</param>
    /// <param name="token">Cancels the cluster lifetime.</param>
    [Test]
    [Arguments(true, false)]
    [Arguments(true, true)]
    [Arguments(false, true)]
    [Timeout(90_000)]
    public async Task Rf5SurvivesLeaderAndPeerLoss(bool stopLeader, bool stopSecondVoter, CancellationToken token)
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
            await using var client = await SquirixClient.ConnectAsync(ConnectOptions(nodes, jwt), DynamicProcessTls.CreateClientOptions(), token);
            var before = await ConfirmAsync(client, id, "before stopping any process", token);
            _ = await Assert.That(before.DataGroups[0].VoterIds.Length).IsEqualTo(5);
            var leader = before.ReportingNodeId;
            var voters = before.MetadataGroup.VoterIds;
            _ = await Assert.That(voters.Length).IsEqualTo(5);
            var cache = await client.GetCacheAsync<string>("quorum", token);
            await cache.SetAsync("before", "acknowledged", cancellationToken: token);
            var first = stopLeader ? leader : Other(leader, voters[4], voters[3]);
            var peer = stopSecondVoter ? Other(leader, voters[0], voters[1]) : Other(leader, nodes[^1].NodeId, nodes[^2].NodeId);
            var remaining = ConnectOptions(nodes, jwt, first, peer);

            _ = await Assert.That(remaining.Endpoints.Count).IsEqualTo(3);
            await Task.WhenAll(StopAsync(first), StopAsync(peer));
            await using var survivors = await SquirixClient.ConnectAsync(remaining, DynamicProcessTls.CreateClientOptions(), token);
            var after = await ConfirmAsync(survivors, id, $"after stopping {first} and {peer}, original catalog voters [{string.Join(", ", voters)}]", token);
            if (stopLeader)
                _ = await Assert.That(after.MetadataGroup.LocalReplica!.CurrentTerm).IsGreaterThan(before.MetadataGroup.LocalReplica!.CurrentTerm);

            await VerifyAvailabilityAsync(survivors, token);
            if (!stopLeader)
                await VerifyMinorityAsync(survivors, after, (first, peer), StopAsync, token);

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

    /// <summary>A replacement voter must restore its vote from disk and form a majority with two founders.</summary>
    /// <param name="token">Cancels the cluster lifetime.</param>
    [Test]
    [Timeout(90_000)]
    public async Task Rf5RestoresReplacementAfterRestart(CancellationToken token)
    {
        using var root = new TempDirectory("catalog-restart");
        var credentials = TestJwtHelper.CreateRandomCredentials();
        var jwt = ConnectionAuthenticationTests.CreateToken(credentials, TimeSpan.FromMinutes(5), "squirix.cluster.manage");
        using var a = new DynamicProcessNode("a") { Management = credentials };
        using var b = new DynamicProcessNode("b") { Management = credentials };
        using var c = new DynamicProcessNode("c") { Management = credentials };
        using var d = new DynamicProcessNode("d") { Management = credentials };
        using var e = new DynamicProcessNode("e") { Management = credentials };
        using var f = new DynamicProcessNode("f") { Management = credentials };
        DynamicProcessNode[] founders = [a, b, c, d, e];
        var id = Guid.NewGuid();
        var path = Path.Join(root, "genesis.json");
        await DynamicDeployment.WriteGenesisAsync((root, path, id), founders, token);
        await File.WriteAllBytesAsync(Path.Join(root, "f.pfx"), SharedClusterCertificates.GetNodePfx(f.NodeId), token);
        var replacement = new JsonObject
        {
            ["OperationId"] = Guid.NewGuid(),
            ["CandidateNodeId"] = f.NodeId,
            ["ReplacedNodeId"] = e.NodeId,
        };
        var starts = new Task<ServerProcess>[founders.Length];
        for (var i = 0; i < starts.Length; i++)
            starts[i] = founders[i].StartAsync(root, id, path, founders.Length, token, metadataReplacement: replacement);

        try
        {
            var processes = await DynamicProcessNode.AwaitClusterStartupAsync(id, founders, starts);
            await using var joined = await f.JoinAsync(root, id, a, founders.Length, token);
            await (Candidate: joined, Replaced: processes[4]).WaitUntilValueAsync(
                static async (live, ct) => await DynamicDeployment.HasLocalGroupAsync(live.Candidate, "cluster-catalog", ct) &&
                                           !await DynamicDeployment.HasLocalGroupAsync(live.Replaced, "cluster-catalog", ct),
                TimeSpan.FromSeconds(55),
                token);
            await using var client = await SquirixClient.ConnectAsync(ConnectOptions([a, b, c, d, f], jwt), DynamicProcessTls.CreateClientOptions(), token);
            await VerifyReplacementAsync(client, id, token);
            var change = await client.Cluster.PauseRebalancingAsync(token);
            _ = await Assert.That(change.Code).IsEqualTo(CommandCode.Applied);
        }
        finally
        {
            await DynamicProcessNode.DisposeStartedAsync(starts);
        }

        await VerifyRestartAsync(root, id, [.. founders, f], jwt, token);
    }

    private static async Task VerifyRestartAsync(string root, Guid id, DynamicProcessNode[] nodes, string jwt, CancellationToken token)
    {
        var starts = new Task<ServerProcess>[nodes.Length];
        for (var i = 0; i < starts.Length; i++)
            starts[i] = nodes[i].StartAsync(root, id, null, 5, token);

        try
        {
            var processes = await DynamicProcessNode.AwaitClusterStartupAsync(id, nodes, starts);
            _ = await Assert.That(await DynamicDeployment.HasLocalGroupAsync(processes[4], "cluster-catalog", token)).IsFalse();
            _ = await Assert.That(await DynamicDeployment.HasLocalGroupAsync(processes[5], "cluster-catalog", token)).IsTrue();
            await Task.WhenAll(processes[2].StopAsync(token), processes[3].StopAsync(token));
            var options = ConnectOptions([nodes[0], nodes[1], nodes[5]], jwt);
            await using var client = await SquirixClient.ConnectAsync(options, DynamicProcessTls.CreateClientOptions(), token);
            await VerifyReplacementAsync(client, id, token);
            var policy = await client.Cluster.GetPlacementAsync(token);
            _ = await Assert.That(policy.Policy!.IsPaused).IsTrue();
            var change = await client.Cluster.ResumeRebalancingAsync(token);
            _ = await Assert.That(change.Code).IsEqualTo(CommandCode.Applied);
        }
        finally
        {
            await DynamicProcessNode.DisposeStartedAsync(starts);
        }
    }

    private static async Task VerifyReplacementAsync(ISquirixClient client, Guid id, CancellationToken token)
    {
        var topology = await ConfirmAsync(client, id, "after replacing e with f", token);
        var voters = topology.MetadataGroup.VoterIds;
        _ = await Assert.That(voters.Length).IsEqualTo(5);
        foreach (var expected in new[] { "a", "b", "c", "d", "f" })
            _ = await Assert.That(voters.AsSpan().Contains(expected)).IsTrue();
    }

    private static SquirixClientOptions ConnectOptions(DynamicProcessNode[] nodes, string jwt, string? first = null, string? second = null)
    {
        var options = new SquirixClientOptions { BearerTokenProvider = _ => ValueTask.FromResult(jwt) };
        foreach (var node in nodes)
        {
            if (!string.Equals(node.NodeId, first, StringComparison.Ordinal) && !string.Equals(node.NodeId, second, StringComparison.Ordinal))
                options.Endpoints.Add(node.Uri);
        }

        return options;
    }

    private static async Task VerifyAvailabilityAsync(ISquirixClient survivors, CancellationToken token)
    {
        var change = await survivors.Cluster.PauseRebalancingAsync(token);
        _ = await Assert.That(change.Code).IsEqualTo(CommandCode.Applied);
        using var probe = new Activity("read and write after RF5 voter loss");
        using var listener = NativeRouteTrace.Listen(probe);
        var recovered = await survivors.GetCacheAsync<string>("quorum", token);
        _ = await Assert.That((await recovered.GetValueAsync("before", token)).Value).IsEqualTo("acknowledged");
        await recovered.SetAsync("after", "committed", cancellationToken: token);
        _ = await Assert.That((await recovered.GetValueAsync("after", token)).Value).IsEqualTo("committed");
    }

    private static async Task VerifyMinorityAsync(
        ISquirixClient client,
        ConfirmedTopology topology,
        (string First, string Second) stopped,
        Func<string, Task> stopAsync,
        CancellationToken token)
    {
        var read = await client.Cluster.GetPlacementAsync(token);
        _ = await Assert.That(read.IsSuccess).IsTrue();
        var request = new PlacementRevision
        {
            ClusterId = read.Policy!.ClusterId,
            ExpectedCatalogRevision = read.Policy.CatalogRevision,
            ExpectedPolicyRevision = read.Policy.PolicyRevision,
        };
        foreach (var node in topology.MetadataGroup.VoterIds)
        {
            if (string.Equals(node, stopped.First, StringComparison.Ordinal) || string.Equals(node, stopped.Second, StringComparison.Ordinal) ||
                string.Equals(node, topology.ReportingNodeId, StringComparison.Ordinal))
                continue;

            await stopAsync(node);
            break;
        }

        var change = await client.Cluster.ResumeRebalancingAsync(request, token);
        _ = await Assert.That(change.Code is CommandCode.NotCatalogLeader or CommandCode.QuorumUnavailable or CommandCode.CatalogNotReady).IsTrue()
            .Because($"two surviving voters cannot commit a catalog change, received {change.Code}");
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
                TestContext.GetRequiredCurrent().Output.WriteLine($"RF5 {phase}, catalog leader={topology.ReportingNodeId}");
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
