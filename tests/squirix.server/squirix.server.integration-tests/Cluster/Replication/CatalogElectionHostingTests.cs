using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Composition;
using Squirix.Server.IntegrationTests.Support;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Observability;
using Squirix.Server.Storage;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Hosting;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Mtls;
using Squirix.Server.TestKit.Networking;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>Starts real mTLS listeners for the metadata voters before any data groups exist.</summary>
public sealed class CatalogElectionHostingTests : NodeIntegrationTestBase
{
    /// <summary>Two explicitly seeded voters elect and commit one genesis even though the third voter has not started.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task DurableGenesisNeedsLiveMajority(CancellationToken cancellationToken)
    {
        var nodes = new[] { new ClusterNode("n1", GetNextHttpUri()), new ClusterNode("n2", GetNextHttpUri()), new ClusterNode("n3", GetNextHttpUri()) };
        ClusterIdentity? identity = null;
        var peers = ClusterIdentity.CreatePeers(nodes, ref identity);
        using var ownedIdentity = identity!;
        var manifest = new GenesisManifest(1, Id(80), [Voter(peers[0], 1), Voter(peers[1], 2), Voter(peers[2], 3)]);
        using var firstDirectory = new TempDirectory("catalog-host-first");
        using var secondDirectory = new TempDirectory("catalog-host-second");
        try
        {
            await using var first = await StartVoterAsync(ownedIdentity, (nodes[0], peers), manifest, firstDirectory, cancellationToken);
            var left = first.Services.Require<CatalogHostState>();
            _ = await Assert.That(left.State!.Current?.Membership).IsNull();

            await using var second = await StartVoterAsync(ownedIdentity, (nodes[1], peers), manifest, secondDirectory, cancellationToken);
            var right = second.Services.Require<CatalogHostState>();
            await (left, right).WaitUntilAsync(
                static pair => pair.left.State!.Current?.Membership != null && pair.right.State!.Current?.Membership != null,
                TimeSpan.FromSeconds(20),
                TimeProvider.System,
                cancellationToken);

            _ = await Assert.That(left.State.Current!.Membership!.Admissions.Length).IsEqualTo(3);
            _ = await Assert.That(left.State.Current.Membership.Revision).IsEqualTo(right.State!.Current!.Membership!.Revision);
            _ = await Assert.That(left.State.Current.Slots).IsNull();
            _ = await Assert.That(first.Services.Require<ReplicaGroupRegistry>().GroupIds.Count).IsEqualTo(1);
            _ = await Assert.That(left.Genesis!.Digest).IsEqualTo(right.Genesis!.Digest);
            var checks = await first.Services.Require<ReadinessMonitor>().CheckAsync(cancellationToken);
            var catalogCheck = Array.Find(checks, static check => string.Equals(check.Name, "catalog_map", StringComparison.Ordinal));
            _ = await Assert.That(catalogCheck).IsEqualTo(("catalog_map", ReadinessResult.Unhealthy("The metadata group has not committed a serving slot map.")));
        }
        finally
        {
            foreach (var node in nodes)
                ListenPortPool.IntegrationTests.ReleasePort(node.Uri.Port);
        }
    }

    private static async Task<ServerApplication> StartVoterAsync(
        ClusterIdentity identity, (ClusterNode Node, ServerPeer[] Peers) members, GenesisManifest manifest, string directory, CancellationToken cancellationToken)
    {
        var topology = new TopologyOptions(members.Peers)
        {
            NodeId = members.Node.NodeId,
            Uri = members.Node.Uri,
            ReplicaCount = 3,
            ReplicationEnabled = true,
            AutomaticFailoverEnabled = true,
            QuorumReadsEnabled = true,
        };
        var (_, options, certificate, _, _) = await ClusterIdentity.ResolveForBindAsync(identity, topology, null, cancellationToken);
        ListenPortPool.IntegrationTests.ReleasePort(topology.Uri.Port);
        return await NodeHost.StartAsync(
            topology,
            new NodeHostStartOptions
            {
                DynamicGenesis = manifest,
                PersistenceOptions = new PersistenceOptions { DataDir = directory },
                MtlsOptions = options,
                Certificate = certificate,
            },
            cancellationToken);
    }

    private static CatalogNodeIdentity Voter(ServerPeer peer, int disk) =>
        new(peer.NodeId, Id(disk), peer.InterNodeUri!, peer.Uri, new UriBuilder("rediss", peer.Uri.Host, ListenPortPool.IntegrationTests.AllocatePort()).Uri);

    private static Guid Id(int value) => new(value, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
}
