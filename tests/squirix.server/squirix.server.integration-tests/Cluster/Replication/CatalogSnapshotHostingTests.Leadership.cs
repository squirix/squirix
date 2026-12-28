using System;
using System.IO;
using System.Net;
using System.Net.Http;
using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Clustering;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Composition;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Mtls;
using Squirix.Server.TestKit.Networking;
using Squirix.Testing.ServerHosting.Cluster.Replication;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Testing.ServerHosting.Support.CatalogTestHost;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

public sealed partial class CatalogSnapshotHostingTests
{
    /// <summary>A late voter receives the observed election result after log compaction.</summary>
    /// <param name="token">Cancels the scenario.</param>
    [Test]
    public async Task ElectionReceiptSurvivesCompaction(CancellationToken token)
    {
        ClusterNode[] nodes = [new("n1", GetNextHttpUri()), new("n2", GetNextHttpUri()), new("n3", GetNextHttpUri())];
        ClusterIdentity? identity = null;
        var peers = ClusterIdentity.CreatePeers(nodes, ref identity);
        using var owned = identity!;
        var genesis = RangeHostingManifest.Create(Guid.NewGuid(), [Voter(peers[0], 1), Voter(peers[1], 2), Voter(peers[2], 3)]) with { EnableLeadershipTransfers = true };
        using var root = new TempDirectory("catalog-transfer-snapshot");
        var path = Path.Join(root, "genesis.json");
        try
        {
            await File.WriteAllBytesAsync(path, JsonSerializer.SerializeToUtf8Bytes(genesis, CatalogGenesisJsonContext.Default.GenesisManifest), token);
            var a = await StartVoterAsync(owned, (nodes[0], peers), path, Path.Join(root, "a"), token, configuration: (null, null, null, Configure));
            await using var aHandle = new SquirixServer.ApplicationHandle(a);
            await using var aServer = new SquirixServer(aHandle);
            var b = await StartVoterAsync(owned, (nodes[1], peers), path, Path.Join(root, "b"), token, configuration: (null, null, null, Configure));
            await using var bHandle = new SquirixServer.ApplicationHandle(b);
            await using var bServer = new SquirixServer(bHandle);
            var view = a.Services.Require<CatalogHostState>();
            await view.WaitUntilAsync(static catalog => catalog.Current?.Ranges?.Revision > 0, TimeSpan.FromSeconds(40), TimeProvider.System, token);
            var leader = await LeaderAsync((a, b), token);
            var metadata = leader.Services.Require<ReplicaGroupCommitters>().FindAuthorized(CatalogLogCommand.GroupId)!;
            var state = await EnableElectionsAsync(metadata, token);
            var group = state.Ranges!.Routes[0].Owner;
            var plan = CreatePlan(a, b, state, group);
            var client = leader.Services.Require<CatalogHandoffPeerClient>();
            await (client, state, plan).WaitUntilValueAsync(
                static async (s, ct) => await s.client.CheckLeadershipAsync(s.state, s.plan, ct),
                TimeSpan.FromSeconds(10),
                token);
            await CommitElectionAsync(metadata, state, plan, token);
            var catalog = leader.Services.Require<CatalogHostState>();
            await catalog.WaitUntilAsync(static c => c.Current?.Ranges?.Metadata.Placement.Leadership != null, TimeSpan.FromSeconds(40), TimeProvider.System, token);
            var receipt = catalog.Current!.Ranges!.Metadata.Transfers[0];
            _ = await Assert.That(receipt.Outcome!.Result).IsEqualTo(RangeLeadershipResult.Elected);
            _ = await Assert.That(receipt.Outcome.Winner).IsEqualTo(plan.Target);
            _ = await Assert.That(receipt.Outcome.Term).IsGreaterThan(plan.LeaderTerm);
            await VerifyTransferRetryAsync(ReferenceEquals(leader, a) ? aServer : bServer, receipt, token);
            var compacted = await CompactAsync(leader, metadata, receipt.Completed, token);
            await using var third = await StartVoterAsync(owned, (nodes[2], peers), path, Path.Join(root, "c"), token);
            await VerifyInstalledPrefixAsync(third, compacted, genesis.Voters[0], token);
            var restored = third.Services.Require<CatalogHostState>().Current!;
            _ = await Assert.That(restored.Ranges!.Metadata.Transfers[0]).IsEqualTo(receipt);
        }
        finally
        {
            CatalogListenPorts.Return(ListenPortPool.IntegrationTests, nodes, genesis.Voters);
        }
    }

    private static void Configure(TestServiceCollection services)
    {
        _ = services.AddSingleton<CommandAuthorizer>(static (_, kind, bearer, _) => ValueTask.FromResult(
            kind == CommandKind.TransferLeadership && string.Equals(bearer, "transfer", StringComparison.Ordinal)
                ? CommandGrant.Administer(Id(720))
                : CommandGrant.Forbidden));
    }

    private static async Task<CatalogCheckpoint> EnableElectionsAsync(ReplicaGroupCommitter metadata, CancellationToken token)
    {
        var state = metadata.Applier.Catalog!.Current!;
        var policy = state.Ranges!.Metadata.Policy with { ObserveOnly = false, Execution = new RangePlacementExecution(true, false, false, false, false) };
        var update = new RangeCatalogCommand(RangeCatalogAction.Policy, state.Revision, Policy: policy);
        var next = await metadata.CommitCatalogAsync(GroupCommands.Range(state, update), token);
        _ = await Assert.That(next.Ranges!.Metadata.Policy.Execution.Leader).IsTrue();
        return next;
    }

    private static RangePlacementIntent CreatePlan(ServerApplication a, ServerApplication b, CatalogCheckpoint state, Guid group)
    {
        var id = group.ToString("N");
        var first = a.Services.Require<ReplicaGroupCommitters>().FindAuthorized(id);
        var source = first == null ? "n2" : "n1";
        var target = first == null ? "n1" : "n2";
        var data = first ?? b.Services.Require<ReplicaGroupCommitters>().FindAuthorized(id)!;
        var binding = new ManualLeadership(
            Guid.NewGuid(),
            state.Membership!.FindNode(source)!.Incarnation,
            state.Membership.FindNode(target)!.Incarnation,
            RangeDecisionLedger.Configuration(state, group));
        return new RangePlacementIntent(
            Guid.NewGuid(),
            state.Ranges!.Metadata.Policy.Revision,
            state.Ranges.Revision,
            RangePlacementKind.Leader,
            group,
            Guid.Empty,
            target,
            0,
            Guid.Empty,
            source,
            0,
            0,
            0,
            0,
            0,
            30,
            data.Tenure!.Term)
        {
            Manual = binding,
        };
    }

    private static async Task CommitElectionAsync(ReplicaGroupCommitter metadata, CatalogCheckpoint state, RangePlacementIntent plan, CancellationToken token)
    {
        // Start at the durable boundary so this recovery test does not depend on foreground telemetry.
        var command = new CatalogLogCommand(
            CatalogLogCommand.RangeVersion,
            state.ClusterId,
            0,
            0,
            CatalogOperation.TransferLeadership,
            null,
            null,
            null,
            Intent: new RangePlacementIntentCommand(state.Revision, plan));
        var pending = await metadata.CommitCatalogAsync(command, token);
        _ = await Assert.That(pending.Ranges!.Metadata.Placement.Pending).IsEqualTo(plan);
    }

    private async Task VerifyTransferRetryAsync(SquirixServer server, LeadershipReceipt receipt, CancellationToken token)
    {
        var plan = receipt.Plan;
        var request = new TransferLeadershipRequest
        {
            ClusterId = (await server.Cluster.GetPlacementAsync(token)).ClusterId,
            GroupId = plan.Group,
            OperationId = plan.Manual!.OperationId,
            Target = new NodeReference { NodeId = plan.Target, Incarnation = plan.Manual.TargetIncarnation },
            ExpectedTerm = plan.LeaderTerm,
            ExpectedVotingConfigurationIndex = plan.Manual.Configuration,
        };
        var embedded = await server.Cluster.TransferLeadershipAsync(request, token);
        _ = await Assert.That(embedded.Code).IsEqualTo(CommandCode.Completed);
        _ = await Assert.That(embedded.Operation!.AcceptedRevision).IsEqualTo(receipt.Accepted);
        _ = await Assert.That(embedded.Operation.TerminalRevision).IsEqualTo(receipt.Completed);
        var body = JsonSerializer.Serialize(request, ClusterCommandJson.Default.TransferLeadershipRequest);
        using var message = new HttpRequestMessage(HttpMethod.Post, new Uri(server.ManagementUri, "/cluster/v1/leadership-transfers"))
        {
            Content = new StringContent(body, Encoding.UTF8, "application/json"),
        };
        message.Headers.Authorization = new AuthenticationHeaderValue("Bearer", "transfer");
        using var response = await HttpClient.SendAsync(message, token);
        _ = await Assert.That(response.StatusCode).IsEqualTo(HttpStatusCode.OK);
        using var document = JsonDocument.Parse(await response.Content.ReadAsStringAsync(token));
        var result = document.RootElement;
        _ = await Assert.That(result.GetProperty("operationRef").GetString()).IsEqualTo(embedded.Operation.OperationRef);
        _ = await Assert.That(result.GetProperty("operation").GetProperty("winnerNodeId").GetString()).IsEqualTo(plan.Target);
    }
}
