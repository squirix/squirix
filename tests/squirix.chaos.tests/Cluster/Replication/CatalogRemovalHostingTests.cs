using System;
using System.IO;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server;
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
using Squirix.Testing.ServerHosting.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Testing.ServerHosting.Support.CatalogTestHost;

namespace Squirix.ChaosTests.Cluster.Replication;

/// <summary>Exercises the committed evacuation across a real catalog election.</summary>
public sealed class CatalogRemovalHostingTests : NodeIntegrationTestBase
{
    private static readonly TimeSpan ProgressTimeout = TimeSpan.FromSeconds(40);

    /// <summary>A replacement that was offline at acceptance can finish without a second request.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    [Timeout(125_000)]
    public async Task ElectionResumesRemoval(CancellationToken token)
    {
        ClusterNode[] nodes = [new("n1", GetNextHttpUri()), new("n2", GetNextHttpUri()), new("n3", GetNextHttpUri()), new("n4", GetNextHttpUri())];
        ClusterIdentity? identity = null;
        var peers = ClusterIdentity.CreatePeers(nodes, ref identity);
        using var owned = identity!;
        using var root = new TempDirectory("catalog-removal");
        var manifest = RangeHostingManifest.Create(Guid.NewGuid(), [Voter(peers[0], 1), Voter(peers[1], 2), Voter(peers[2], 3)], 1);
        var candidate = Voter(peers[3], 4);
        var path = Path.Join(root, "genesis.json");
        var join = new JoinOptions
        {
            PeerAddress = candidate.PeerAddress,
            NativeAddress = candidate.NativeAddress,
            RespAddress = candidate.RespAddress,
            Seeds = [JoinSeed(peers[0]), JoinSeed(peers[1]), JoinSeed(peers[2])],
        };

        try
        {
            await File.WriteAllBytesAsync(path, JsonSerializer.SerializeToUtf8Bytes(manifest, CatalogGenesisJsonContext.Default.GenesisManifest), token);
            await using var a = await StartVoterAsync(owned, (nodes[0], peers), path, Path.Join(root, "a"), token);
            await using var b = await StartVoterAsync(owned, (nodes[1], peers), path, Path.Join(root, "b"), token);
            await a.Services.Require<CatalogHostState>().WaitUntilAsync(static view => view.Current?.Ranges?.Revision > 0, ProgressTimeout, TimeProvider.System, token);
            await using (var unused = await StartVoterAsync(owned, (nodes[3], peers), null, Path.Join(root, "d"), token, (join, manifest.ClusterId)))
                await EnrollHostAsync((a, b), candidate.NodeId, token);

            var (observer, removal) = await RemoveLeaderAsync(a, b, manifest, token);
            await using var c = await StartVoterAsync(owned, (nodes[2], peers), path, Path.Join(root, "c"), token);
            await using var d = await StartVoterAsync(owned, (nodes[3], peers), null, Path.Join(root, "d"), token, (join, manifest.ClusterId));
            await VerifyPromotionsAsync(observer, removal, token);
            var first = string.Equals(removal.Request.NodeId, nodes[0].NodeId, StringComparison.Ordinal);
            await using var old = await StartVoterAsync(owned, (nodes[first ? 0 : 1], peers), path, Path.Join(root, first ? "a" : "b"), token);
            var stale = old.Services.Require<CatalogHostState>();
            await stale.WaitUntilAsync(static view => view.LocalAdmission == CatalogJoinStatus.Rejected, ProgressTimeout, TimeProvider.System, token);
            _ = await Assert.That(stale.Serving).IsNull();
            _ = await Assert.That(observer.AuthorizesPeer(removal.Request.NodeId)).IsFalse();
            await VerifyRetryAsync([first ? b : a, c, d], removal, observer.Current!.Membership!.Retirements[0].Revision, token);
        }
        finally
        {
            CatalogListenPorts.Return(ListenPortPool.IntegrationTests, nodes, manifest.Voters, candidate);
        }
    }

    private static async Task<(CatalogHostState Observer, CatalogRemoval Removal)> RemoveLeaderAsync(ServerApplication a, ServerApplication b, GenesisManifest manifest, CancellationToken token)
    {
        var first = a.Services.Require<ReplicaGroupCommitters>().FindAuthorized(CatalogLogCommand.GroupId) != null;
        var leader = first ? a : b;
        var target = manifest.Voters[first ? 0 : 1];
        var observer = (first ? b : a).Services.Require<CatalogHostState>();
        var request = new CatalogRemovalRequest(manifest.ClusterId, Guid.NewGuid(), target.NodeId, target.Incarnation);
        await using var handle = new SquirixServer.ApplicationHandle(leader);
        await using var server = new SquirixServer(handle);
        var cluster = server.Cluster;
        _ = await Assert.That(cluster.Capabilities.SupportsDynamicCluster).IsTrue();
        var input = ToRequest(request);
        _ = NodeExceptionAssert.For<OperationCanceledException>().Throws(
            (cluster, input),
            static pair => _ = pair.cluster.RemoveNodeAsync(pair.input, new CancellationToken(true)));
        var stale = await cluster.RemoveNodeAsync(ToRequest(request with { Incarnation = Guid.NewGuid() }), token);
        _ = await Assert.That(stale.Code).IsEqualTo(CommandCode.InvalidIdentity);
        _ = await Assert.That(stale.Operation).IsNull();

        // Discard the first reply. Reconcile from the caller's original identity alone.
        _ = await cluster.SubmitRemoveNodeAsync(input, token);
        var result = await cluster.SubmitRemoveNodeAsync(input, token);
        _ = await Assert.That(result.Outcome).IsEqualTo(CommandOutcome.Accepted);
        _ = await Assert.That(result.Operation?.Stage).IsEqualTo("Data");
        _ = await Assert.That(result.RemovalStatus?.RemainingGroups).IsEqualTo(2);
        var retry = await cluster.SubmitRemoveNodeAsync(input, token);
        _ = await Assert.That(retry.Operation!.OperationRef).IsEqualTo(result.Operation!.OperationRef);
        _ = await Assert.That(retry.RemovalStatus?.RemainingGroups).IsEqualTo(2);
        await observer.WaitUntilAsync(static view => view.Current?.Groups?.Placements[0].Learner != null, ProgressTimeout, TimeProvider.System, token);
        var removal = observer.Current!.Ranges!.Metadata.Removal!;
        _ = await Assert.That(removal.Request).IsEqualTo(request);
        _ = await Assert.That(removal.Steps.Length).IsEqualTo(2);
        _ = await Assert.That(observer.Current.MetadataLearners.IsEmpty).IsTrue();
        _ = await Assert.That(result.Operation?.AcceptedRevision).IsEqualTo(removal.Revision);
        return (observer, removal);
    }

    private static RemoveNodeRequest ToRequest(CatalogRemovalRequest request) => new()
    {
        ClusterId = request.ClusterId,
        OperationId = request.OperationId,
        NodeId = request.NodeId,
        Incarnation = request.Incarnation,
    };

    private static async Task VerifyRetryAsync(ServerApplication[] hosts, CatalogRemoval removal, ulong retirement, CancellationToken token)
    {
        await hosts.WaitUntilAsync(static all => FindLeader(all) != null, ProgressTimeout, TimeProvider.System, token);
        await using var handle = new SquirixServer.ApplicationHandle(FindLeader(hosts)!);
        await using var server = new SquirixServer(handle);
        var cluster = server.Cluster;
        var query = new PageQuery
        {
            OperationId = removal.Request.OperationId,
            OperationKind = OperationKind.NodeRemoval,
            Confirmed = true,
        };
        var history = await cluster.GetOperationsAsync(query, token);
        _ = await Assert.That(history.Items!.Count).IsEqualTo(1);
        var prior = history.Items[0];
        _ = await Assert.That(prior.TerminalRevision).IsEqualTo(retirement);
        var result = await cluster.RemoveNodeAsync(ToRequest(removal.Request), token);
        _ = await Assert.That(result.Outcome).IsEqualTo(CommandOutcome.Completed);
        _ = await Assert.That(result.RemovalStatus?.Stage).IsEqualTo("Removed");
        _ = await Assert.That(result.RemovalStatus?.Revision).IsEqualTo(retirement);
        _ = await Assert.That(result.Operation?.OperationRef).IsEqualTo(prior.OperationRef);
        _ = await Assert.That(result.CatalogRevision).IsEqualTo(prior.CatalogRevision);
        var wrong = await cluster.RemoveNodeAsync(ToRequest(removal.Request with { Incarnation = Guid.NewGuid() }), token);
        _ = await Assert.That(wrong.Code).IsEqualTo(CommandCode.InvalidIdentity);
        _ = await Assert.That(wrong.Operation).IsNull();
        return;

        static ServerApplication? FindLeader(ServerApplication[] all)
        {
            foreach (var host in all)
            {
                if (IsLeader(host))
                    return host;
            }

            return null;
        }

        static bool IsLeader(ServerApplication host)
        {
            return host.Services.Require<ReplicaGroupCommitters>().FindAuthorized(CatalogLogCommand.GroupId)?.Tenure is { Authorized: true };
        }
    }

    private static async Task VerifyPromotionsAsync(CatalogHostState observer, CatalogRemoval removal, CancellationToken token)
    {
        await observer.WaitUntilAsync(static view => view.Current?.Membership?.Retirements.Length == 1, ProgressTimeout, TimeProvider.System, token);
        var state = observer.Current!;
        var data = state.Groups!.Placements[0];
        var metadata = state.MetadataLearners[0];
        var completed = state.Membership!.Retirements[0];
        _ = await Assert.That(completed.Removal.SameAs(removal)).IsTrue();
        _ = await Assert.That(state.Ranges!.Metadata.Removal).IsNull();
        _ = await Assert.That(metadata.Promotion).IsNotNull();
        _ = await Assert.That(metadata.PromotionRevision < completed.Revision).IsTrue();
        _ = await Assert.That(data.Learner!.Plan).IsEqualTo(removal.Steps[0]);
        _ = await Assert.That(data.Learner.PromotionRevision > removal.Revision && data.Learner.PromotionRevision < metadata.Revision).IsTrue();
        _ = await Assert.That(data.IsAssigned(removal.Request.NodeId)).IsFalse();
        _ = await Assert.That(metadata.Plan).IsEqualTo(removal.Steps[1]);
        _ = await Assert.That(state.MetadataVoting!.CanVote(removal.Request.NodeId)).IsFalse();
        _ = await Assert.That(state.MetadataVoting.CanVote("n4")).IsTrue();
    }
}
