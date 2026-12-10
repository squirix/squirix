using System;
using System.IO;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Composition;
using Squirix.Server.IntegrationTests.Support;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Mtls;
using Squirix.Server.TestKit.Networking;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.IntegrationTests.Cluster.Replication.CatalogElectionHostingTests;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>Transfers a compacted metadata log to a voter and replays a later committed suffix over the peer listener.</summary>
public sealed class CatalogSnapshotHostingTests : NodeIntegrationTestBase
{
    /// <summary>A late voter installs the durable catalog snapshot and applies a subsequent admission through normal replication.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task LateVoterInstallsCatalogAndSuffix(CancellationToken token)
    {
        ClusterNode[] nodes = [new("n1", GetNextHttpUri()), new("n2", GetNextHttpUri()), new("n3", GetNextHttpUri()), new("n4", GetNextHttpUri()), new("n5", GetNextHttpUri())];
        ClusterIdentity? identity = null;
        var peers = ClusterIdentity.CreatePeers(nodes, ref identity);
        using var ownedIdentity = identity!;
        var admissions = new[] { Voter(peers[0], 1), Voter(peers[1], 2), Voter(peers[2], 3), Voter(peers[3], 4), Voter(peers[4], 5) };
        var genesis = new GenesisManifest(1, Guid.NewGuid(), [admissions[0], admissions[1], admissions[2]]);
        using var directory = new TempDirectory("catalog-snapshot-host");
        var manifest = Path.Join(directory, "genesis.json");
        try
        {
            await File.WriteAllBytesAsync(manifest, JsonSerializer.SerializeToUtf8Bytes(genesis, CatalogGenesisJsonContext.Default.GenesisManifest), token);
            await using var first = await StartVoterAsync(ownedIdentity, (nodes[0], peers), manifest, Path.Join(directory, "a"), token);
            await using var second = await StartVoterAsync(ownedIdentity, (nodes[1], peers), manifest, Path.Join(directory, "b"), token);
            var view = first.Services.Require<CatalogHostState>();
            await view.WaitUntilAsync(static catalog => catalog.Current?.Slots != null, TimeSpan.FromSeconds(40), TimeProvider.System, token);
            using var channel = CreateBinaryChannel(nodes[0].Uri);
            await VerifyWriteAsync(new CacheWireClient(channel), "data-outside-metadata", token);
            var leader = await LeaderAsync((first, second), token);
            var metadata = leader.Services.Require<ReplicaGroupCommitters>().FindAuthorized(CatalogLogCommand.GroupId)!;
            var admitted = await AdmitAsync(metadata, genesis.ClusterId, admissions[3], token);
            var compacted = await CompactAsync(leader, metadata, admitted, token);

            await using var third = await StartVoterAsync(ownedIdentity, (nodes[2], peers), manifest, Path.Join(directory, "c"), token);
            await VerifyInstalledPrefixAsync(third, compacted, admissions[3], token);
            var applied = await AdmitAsync(metadata, genesis.ClusterId, admissions[4], token);
            await VerifySuffixAsync(third, applied, admissions[4], nodes[2].Uri, token);
        }
        finally
        {
            foreach (var node in nodes)
                ListenPortPool.IntegrationTests.ReleasePort(node.Uri.Port);
            foreach (var member in admissions)
                ListenPortPool.IntegrationTests.ReleasePort(member.RespAddress.Port);
        }
    }

    private static async Task<ServerApplication> LeaderAsync((ServerApplication First, ServerApplication Second) nodes, CancellationToken token)
    {
        await nodes.WaitUntilAsync(static view => Authorized(view.First) || Authorized(view.Second), token);
        return Authorized(nodes.First) ? nodes.First : nodes.Second;
    }

    private static bool Authorized(ServerApplication node) => node.Services.Require<ReplicaGroupCommitters>().FindAuthorized(CatalogLogCommand.GroupId) != null;

    private static async Task<ulong> AdmitAsync(ReplicaGroupCommitter metadata, Guid cluster, CatalogNodeIdentity node, CancellationToken token)
    {
        var request = new CatalogJoinRequest(cluster, Guid.NewGuid(), CatalogMembership.AdmissionVersion, node);
        var command = new CatalogLogCommand(1, cluster, 0, 0, CatalogOperation.Admit, null, request, node.NodeId);
        var result = await metadata.CommitCatalogAsync(command, token);
        _ = await Assert.That(result.Membership!.FindNode(node.NodeId)).IsEqualTo(node);
        return result.Revision;
    }

    private static async Task<ulong> CompactAsync(ServerApplication leader, ReplicaGroupCommitter committer, ulong through, CancellationToken token)
    {
        var journal = leader.Services.Require<IJournalCoordinator>();
        _ = await Assert.That(committer.Registry.TryGetLog(CatalogLogCommand.GroupId, out var log)).IsTrue();
        await (Committer: committer, Journal: journal, Log: log!, Through: through).WaitUntilValueAsync(
            static async (state, stopping) =>
            {
                _ = await state.Committer.CompactOwnedLogAsync(new ReplicaLogCompactionPolicy(1, 1, 1), state.Journal, stopping);
                return (await state.Log.GetRetentionAsync(stopping)).SnapshotIndex >= state.Through;
            },
            TimeSpan.FromSeconds(30),
            token);
        return (await log!.GetRetentionAsync(token)).SnapshotIndex;
    }

    private static async Task VerifyInstalledPrefixAsync(ServerApplication voter, ulong compactedThrough, CatalogNodeIdentity expected, CancellationToken token)
    {
        var catalogue = voter.Services.Require<CatalogHostState>();
        var registry = voter.Services.Require<ReplicaGroupRegistry>();
        _ = await Assert.That(registry.TryGetLog(CatalogLogCommand.GroupId, out var log)).IsTrue();
        await (Log: log!, compactedThrough).WaitUntilValueAsync(
            static async (state, stopping) => (await state.Log.GetRetentionAsync(stopping)).SnapshotIndex >= state.compactedThrough,
            TimeSpan.FromSeconds(45),
            token);
        await (catalogue, expected).WaitUntilAsync(static state => state.catalogue.Current?.Membership?.FindNode(state.expected.NodeId) == state.expected, token);
        _ = await Assert.That(catalogue.Current!.Slots).IsNotNull();
    }

    private static async Task VerifySuffixAsync(ServerApplication voter, ulong through, CatalogNodeIdentity expected, Uri endpoint, CancellationToken token)
    {
        var catalogue = voter.Services.Require<CatalogHostState>();
        await (catalogue, through).WaitUntilAsync(static state => state.catalogue.Current?.Revision >= state.through, token);
        _ = await Assert.That(catalogue.Current!.Membership!.FindNode(expected.NodeId)).IsEqualTo(expected);
        const string key = "data-outside-metadata";
        var leader = await DynamicTopologyProbe.FindServingNodeAsync(endpoint, key, 1, null, token);
        using var channel = CreateBinaryChannel(leader);
        var read = await new CacheWireClient(channel).GetValueAsync(new GetValueAsyncRequest { CacheName = "default", Key = key }, cancellationToken: token);
        _ = await Assert.That(read.Value!.StringValue).IsEqualTo("catalog-ready");
    }
}
