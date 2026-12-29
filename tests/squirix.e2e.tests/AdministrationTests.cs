using System;
using System.IO;
using System.Text.Json.Nodes;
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

/// <summary>Exercises the SDK against three independent JWT-protected catalog voters.</summary>
[NotInParallel]
public sealed class AdministrationTests
{
    /// <summary>Reads confirmed state, pages members and follows a policy change from a snapshot cursor.</summary>
    /// <param name="token">Cancels the cluster lifetime.</param>
    [Test]
    [Timeout(90_000)]
    public async Task ManagesRunningCatalog(CancellationToken token)
    {
        using var root = new TempDirectory("binary-administration");
        var credentials = TestJwtHelper.CreateRandomCredentials();
        using var first = new DynamicProcessNode("n1") { Management = credentials };
        using var second = new DynamicProcessNode("n2") { Management = credentials };
        using var third = new DynamicProcessNode("n3") { Management = credentials };
        DynamicProcessNode[] nodes = [first, second, third];
        var clusterId = Guid.NewGuid();
        var path = Path.Join(root, "genesis.json");
        await DynamicDeployment.WriteGenesisAsync((root, path, clusterId), nodes, token);
        var genesis = JsonNode.Parse(await File.ReadAllTextAsync(path, token))!.AsObject();
        genesis["EnablePlacementEvaluations"] = true;
        await File.WriteAllTextAsync(path, genesis.ToJsonString(), token);
        var starts = new Task<ServerProcess>[nodes.Length];
        for (var index = 0; index < nodes.Length; index++)
            starts[index] = nodes[index].StartAsync(root, clusterId, path, nodes.Length, token);

        try
        {
            var processes = await DynamicProcessNode.AwaitClusterStartupAsync(clusterId, nodes, starts);
            var jwt = ConnectionAuthenticationTests.CreateToken(credentials, TimeSpan.FromMinutes(5), "squirix.cluster.manage");
            var source = await VerifyLeaderAsync(nodes, clusterId, jwt, token);
            await CheckFailoverAsync(processes, clusterId, jwt, source, token);
        }
        finally
        {
            await DynamicProcessNode.DisposeStartedAsync(starts);
        }
    }

    private static async Task CheckFailoverAsync(ServerProcess[] processes, Guid clusterId, string jwt, Uri source, CancellationToken token)
    {
        var options = new SquirixClientOptions { BearerTokenProvider = _ => ValueTask.FromResult(jwt) };
        foreach (var process in processes)
        {
            if (process.Uri != source)
                options.Endpoints.Add(process.Uri);
        }

        options.Endpoints.Add(source);

        await using var client = await SquirixClient.ConnectAsync(options, DynamicProcessTls.CreateClientOptions(), token);
        var local = await client.Cluster.GetSnapshotAsync(clusterId, token);
        var before = await client.Cluster.GetConfirmedTopologyAsync(clusterId, token);
        var policy = (await client.Cluster.GetPlacementAsync(token)).Policy!;
        var request = new RebalanceRequest
        {
            ClusterId = clusterId,
            ExpectedCatalogRevision = policy.CatalogRevision,
            ExpectedPolicyRevision = policy.PolicyRevision,
        };
        var decision = await client.Cluster.RebalanceAsync(request, token);
        _ = await Assert.That(decision.OperationId).IsEqualTo(request.OperationId);
        var leader = before.Topology!.ReportingNodeId;
        await VerifySourceAsync(client, local.Snapshot!, request.OperationId, token);
        var index = int.Parse(leader.AsSpan(1), System.Globalization.CultureInfo.InvariantCulture) - 1;
        await processes[index].StopAsync(token);
        while (true)
        {
            var next = await client.Cluster.GetConfirmedTopologyAsync(clusterId, token);
            if (next.IsSuccess)
            {
                _ = await Assert.That(next.Topology.ReportingNodeId).IsNotEqualTo(leader);
                _ = await Assert.That(next.Topology.ClusterId).IsEqualTo(clusterId);
                var replay = await client.Cluster.RebalanceAsync(request, token);
                _ = await Assert.That(replay.Operation!.OperationRef).IsEqualTo(decision.Operation!.OperationRef);
                _ = await Assert.That(replay.Operation.TerminalRevision).IsEqualTo(decision.Operation.TerminalRevision);
                return;
            }

            await Task.Delay(TimeSpan.FromMilliseconds(100), TimeProvider.System, token);
        }
    }

    private static async Task VerifySourceAsync(ISquirixClient client, Snapshot snapshot, Guid operationId, CancellationToken token)
    {
        await foreach (var change in client.Cluster.WatchAsync(snapshot.EventCursor, token))
        {
            _ = await Assert.That(change.ReportingNodeId).IsEqualTo(snapshot.Topology.ReportingNodeId);
            if (change.OperationId == operationId)
                return;
        }

        Assert.Fail("The watch did not resume on the snapshot source.");
    }

    private static async Task<Uri> VerifyLeaderAsync(DynamicProcessNode[] nodes, Guid id, string jwt, CancellationToken token)
    {
        Func<CancellationToken, ValueTask<string>> provider = _ => ValueTask.FromResult(jwt);
        while (true)
        {
            foreach (var node in nodes)
            {
                var options = new SquirixClientOptions { BearerTokenProvider = provider };
                options.Endpoints.Add(node.Uri);
                await using var client = await SquirixClient.ConnectAsync(options, DynamicProcessTls.CreateClientOptions(), token);
                var read = await client.Cluster.GetConfirmedSnapshotAsync(id, token);
                if (!read.IsSuccess)
                {
                    _ = await Assert.That(read.Status is ReadStatus.NotCatalogLeader or ReadStatus.CatalogNotReady or ReadStatus.QuorumUnavailable).IsTrue();
                    continue;
                }

                _ = await Assert.That(read.Snapshot.ClusterId).IsEqualTo(id);
                _ = await Assert.That(read.Snapshot.Topology.Members.Length).IsEqualTo(3);
                await CheckPagesAsync(client, token);
                await CheckPolicyAsync(client, token);
                await CheckEvaluationAsync(client, token);
                await CheckCancellationAsync(client, token);
                return node.Uri;
            }

            await Task.Delay(TimeSpan.FromMilliseconds(100), TimeProvider.System, token);
        }
    }

    private static async Task CheckPagesAsync(ISquirixClient client, CancellationToken token)
    {
        var cluster = client.Cluster;
        var first = await cluster.GetNodesAsync(new PageQuery { Confirmed = true, Limit = 1 }, token);
        _ = await Assert.That(first.IsConfirmed).IsTrue();
        _ = await Assert.That(first.Items!.Count).IsEqualTo(1);
        var next = await cluster.GetNodesAsync(first.Continuation!.ToQuery(), token);
        _ = await Assert.That(next.Items!.Count).IsEqualTo(1);
        _ = await Assert.That(next.Items[0].NodeId).IsNotEqualTo(first.Items[0].NodeId);
        var node = await cluster.GetNodeAsync(first.Items[0].NodeId, token);
        _ = await Assert.That(node.Member!.Incarnation).IsEqualTo(first.Items[0].Incarnation);
        var group = await cluster.GetMetadataGroupAsync(token);
        _ = await Assert.That(group.Group!.VoterIds.Length).IsEqualTo(3);
        var ranges = await cluster.GetRangesAsync(cancellationToken: token);
        _ = await Assert.That(ranges.Items!.Count).IsEqualTo(3);
    }

    private static async Task CheckCancellationAsync(ISquirixClient client, CancellationToken token)
    {
        var read = await client.Cluster.GetConfirmedSnapshotAsync(cancellationToken: token);
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(token);
        var pending = DrainAsync(client, read.Snapshot!.EventCursor, stop.Token);
        await stop.CancelAsync();
        _ = await NodeAsyncAssert.ThrowsAnyAsync<OperationCanceledException>(pending, TimeSpan.FromSeconds(5), TimeProvider.System, token);
        var next = await client.Cluster.GetConfirmedSnapshotAsync(cancellationToken: token);
        _ = await Assert.That(next.IsSuccess).IsTrue();
    }

    private static async Task DrainAsync(ISquirixClient client, string cursor, CancellationToken token)
    {
        await foreach (var _ in client.Cluster.WatchAsync(cursor, token))
            token.ThrowIfCancellationRequested();
    }

    private static async Task CheckEvaluationAsync(ISquirixClient client, CancellationToken token)
    {
        var cluster = client.Cluster;
        var snapshot = await cluster.GetConfirmedSnapshotAsync(cancellationToken: token);
        var result = await cluster.RebalanceAsync(token);
        _ = await Assert.That(result.Operation!.IsTerminal).IsTrue();
        _ = await Assert.That(result.Operation.Kind).IsEqualTo(OperationKind.PlacementEvaluation);
        await foreach (var change in cluster.WatchAsync(snapshot.Snapshot!.EventCursor, token))
        {
            if (change.OperationId != result.Operation.OperationId)
                continue;

            _ = await Assert.That(change.OperationRef).IsEqualTo(result.Operation.OperationRef);
            var lookup = await cluster.GetOperationAsync(change.OperationRef!, token);
            var query = new OperationQuery { OperationRef = change.OperationRef! };
            var selected = await cluster.GetOperationAsync(query, token);
            _ = await Assert.That(lookup.IsConfirmed && selected.IsConfirmed).IsTrue();
            _ = await Assert.That(selected.Operation!.OperationRef).IsEqualTo(result.Operation.OperationRef);
            _ = await Assert.That(lookup.Operation!.TerminalRevision).IsEqualTo(result.Operation.TerminalRevision);
            return;
        }

        Assert.Fail("No retained operation reference was published.");
    }

    private static async Task CheckPolicyAsync(ISquirixClient client, CancellationToken token)
    {
        var cluster = client.Cluster;
        var snapshot = await cluster.GetConfirmedSnapshotAsync(cancellationToken: token);
        var cursor = snapshot.Snapshot!.EventCursor;
        var read = await cluster.GetPlacementAsync(token);
        var policy = read.Policy!;
        policy.IsPaused = !policy.IsPaused;
        var command = await cluster.ApplyPlacementAsync(policy, token);
        _ = await Assert.That(command.Code).IsEqualTo(CommandCode.Applied);
        await foreach (var change in cluster.WatchAsync(cursor, token))
        {
            if (change.Kind != EventKind.PolicyChanged)
                continue;

            _ = await Assert.That(change.CatalogRevision).IsEqualTo(command.ChangeRevision);
            return;
        }

        Assert.Fail("The watch ended before the committed policy change.");
    }
}
