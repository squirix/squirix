using System;
using System.IO;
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
    /// <summary>A successor closes a committed claim without consuming the old coordinator's pass.</summary>
    /// <param name="token">Cancels the scenario.</param>
    [Test]
    public async Task EvaluationOwnerStopsBeforeSampling(CancellationToken token)
    {
        ClusterNode[] nodes = [new("n1", GetNextHttpUri()), new("n2", GetNextHttpUri()), new("n3", GetNextHttpUri())];
        ClusterIdentity? identity = null;
        var peers = ClusterIdentity.CreatePeers(nodes, ref identity);
        using var owned = identity!;
        var genesis = RangeHostingManifest.Create(Guid.NewGuid(), [Voter(peers[0], 1), Voter(peers[1], 2), Voter(peers[2], 3)]) with { EnablePlacementEvaluations = true };
        using var root = new TempDirectory("catalog-evaluation");
        var path = Path.Join(root, "genesis.json");
        try
        {
            await File.WriteAllBytesAsync(path, JsonSerializer.SerializeToUtf8Bytes(genesis, CatalogGenesisJsonContext.Default.GenesisManifest), token);
            var first = await StartVoterAsync(owned, (nodes[0], peers), path, Path.Join(root, "a"), token);
            await using var a = new SquirixServer.ApplicationHandle(first);
            await using var left = new SquirixServer(a);
            var second = await StartVoterAsync(owned, (nodes[1], peers), path, Path.Join(root, "b"), token);
            await using var b = new SquirixServer.ApplicationHandle(second);
            await using var right = new SquirixServer(b);
            var view = first.Services.Require<CatalogHostState>();
            await view.WaitUntilAsync(static c => c.Current?.Ranges?.Revision > 0, TimeSpan.FromSeconds(40), TimeProvider.System, token);
            var leader = await LeaderAsync((first, second), token);
            var (owner, survivor, remaining) = ReferenceEquals(first, leader) ? (left, second, right) : (right, first, left);
            var metadata = leader.Services.Require<ReplicaGroupCommitters>().FindAuthorized(CatalogLogCommand.GroupId)!;
            var state = await EnableElectionsAsync(metadata, token);
            var request = new RebalanceRequest
            {
                ClusterId = state.ClusterId,
                OperationId = Guid.NewGuid(),
                ExpectedCatalogRevision = state.Revision,
                ExpectedPolicyRevision = state.Ranges!.Metadata.Policy.Revision,
            };
            var accepted = await owner.Cluster.SubmitRebalanceAsync(request, token);
            _ = await Assert.That(accepted.Code).IsEqualTo(CommandCode.Accepted);
            await CancelWaitAsync(owner, request, token);
            await leader.StopAsync(token);
            var third = await StartVoterAsync(owned, (nodes[2], peers), path, Path.Join(root, "c"), token);
            await using var c = new SquirixServer.ApplicationHandle(third);
            await using var replacement = new SquirixServer(c);
            var successor = await LeaderAsync((survivor, third), token);
            await VerifyInterruptedAsync(successor, ReferenceEquals(successor, survivor) ? remaining : replacement, request, accepted.Operation!, token);
        }
        finally
        {
            CatalogListenPorts.Return(ListenPortPool.IntegrationTests, nodes, genesis.Voters);
        }
    }

    private static async Task CancelWaitAsync(SquirixServer owner, RebalanceRequest request, CancellationToken token)
    {
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(token);
        var waiting = owner.Cluster.RebalanceAsync(request, stop.Token);
        await stop.CancelAsync();
        _ = await NodeAsyncAssert.ThrowsAnyAsync<OperationCanceledException>(waiting, TimeSpan.FromSeconds(5), TimeProvider.System, token);
    }

    private static async Task VerifyInterruptedAsync(ServerApplication successor, SquirixServer server, RebalanceRequest request, Operation accepted, CancellationToken token)
    {
        var catalog = successor.Services.Require<CatalogHostState>();
        await catalog.WaitUntilAsync(
            static c => c.Current?.Ranges?.Metadata.Evaluations is [{ Completed: > 0 }],
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            token);
        var retry = await server.Cluster.RebalanceAsync(request, token);
        _ = await Assert.That(retry.OperationId).IsEqualTo(request.OperationId);
        _ = await Assert.That(retry.Code).IsEqualTo(CommandCode.Unknown);
        _ = await Assert.That(retry.Operation!.OperationRef).IsEqualTo(accepted.OperationRef);
        _ = await Assert.That(retry.Operation.TerminalRevision).IsNotNull();
        _ = await Assert.That(catalog.Current!.Ranges!.Metadata.Placement.Pending).IsNull();
        var committer = successor.Services.Require<ReplicaGroupCommitters>().FindAuthorized(CatalogLogCommand.GroupId)!;
        _ = await CompactAsync(successor, committer, retry.Operation.TerminalRevision!.Value, token);
        var retained = await server.Cluster.RebalanceAsync(request, token);
        _ = await Assert.That(retained.Operation!.TerminalRevision).IsEqualTo(retry.Operation.TerminalRevision);
    }
}
