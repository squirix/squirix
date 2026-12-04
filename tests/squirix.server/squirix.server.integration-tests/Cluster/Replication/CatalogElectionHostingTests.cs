using System;
using System.IO;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Composition;
using Squirix.Server.IntegrationTests.Support;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Observability;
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
    /// <summary>Two configured voters commit genesis, then a returning voter reloads it without the original manifest file.</summary>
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
        using var manifestDirectory = new TempDirectory("catalog-explicit-manifest");
        var path = Path.Join(manifestDirectory, "genesis.json");
        await File.WriteAllBytesAsync(path, JsonSerializer.SerializeToUtf8Bytes(manifest, CatalogGenesisJsonContext.Default.GenesisManifest), cancellationToken);
        try
        {
            var durableRevision = await CommitGenesisAsync(ownedIdentity, nodes, peers, (firstDirectory, secondDirectory), path, cancellationToken);
            File.Delete(path);

            await using var resumed = await StartVoterAsync(ownedIdentity, (nodes[0], peers), null, firstDirectory, cancellationToken);
            var recovered = resumed.Services.Require<CatalogHostState>();
            _ = await Assert.That(recovered.Genesis!.Manifest.ClusterId).IsEqualTo(manifest.ClusterId);
            _ = await Assert.That(recovered.State!.Current!.Membership!.Revision).IsEqualTo(durableRevision);
        }
        finally
        {
            foreach (var node in nodes)
                ListenPortPool.IntegrationTests.ReleasePort(node.Uri.Port);
        }
    }

    private static async Task<ulong> CommitGenesisAsync(
        ClusterIdentity identity,
        ClusterNode[] nodes,
        ServerPeer[] peers,
        (string First, string Second) directories,
        string path,
        CancellationToken cancellationToken)
    {
        await using var first = await StartVoterAsync(identity, (nodes[0], peers), path, directories.First, cancellationToken);
        var left = first.Services.Require<CatalogHostState>();
        _ = await Assert.That(left.State!.Current?.Membership).IsNull();

        await using var second = await StartVoterAsync(identity, (nodes[1], peers), path, directories.Second, cancellationToken);
        var right = second.Services.Require<CatalogHostState>();
        await (left, right).WaitUntilAsync(
            static pair => pair.left.State!.Current?.Membership != null && pair.right.State!.Current?.Membership != null,
            TimeSpan.FromSeconds(20),
            TimeProvider.System,
            cancellationToken);

        var membership = left.State.Current!.Membership!;
        _ = await Assert.That(membership.Admissions.Length).IsEqualTo(3);
        _ = await Assert.That(membership.Revision).IsEqualTo(right.State!.Current!.Membership!.Revision);
        _ = await Assert.That(left.State.Current.Slots).IsNull();
        _ = await Assert.That(first.Services.Require<ReplicaGroupRegistry>().GroupIds.Count).IsEqualTo(1);
        _ = await Assert.That(left.Genesis!.Digest).IsEqualTo(right.Genesis!.Digest);
        var checks = await first.Services.Require<ReadinessMonitor>().CheckAsync(cancellationToken);
        var catalogCheck = Array.Find(checks, static check => string.Equals(check.Name, "catalog_map", StringComparison.Ordinal));
        _ = await Assert.That(catalogCheck).IsEqualTo(("catalog_map", ReadinessResult.Unhealthy("The metadata group has not committed a serving slot map.")));
        return membership.Revision;
    }

    private static async Task<ServerApplication> StartVoterAsync(
        ClusterIdentity identity, (ClusterNode Node, ServerPeer[] Peers) members, string? path, string directory, CancellationToken cancellationToken)
    {
        var topology = new TopologyOptions(members.Peers) { NodeId = members.Node.NodeId, Uri = members.Node.Uri, ReplicaCount = 3 };
        var (_, mtls, certificate, _, _) = await ClusterIdentity.ResolveForBindAsync(identity, topology, null, cancellationToken);
        var services = TestNodeBuilder.CreateServices();
        _ = await services.ConfigureNodeAsync(
            options =>
            {
                options.NodeId = members.Node.NodeId;
                options.Uri = members.Node.Uri;
                options.DynamicClusterEnabled = true;
                options.GenesisManifestPath = path;
                options.ReplicaCount = 3;
                options.ReplicationEnabled = true;
                options.AutomaticFailoverEnabled = true;
                options.QuorumReadsEnabled = true;
                options.UsePersistence(directory);
            },
            null,
            false,
            args =>
            {
                args.MtlsOptions = mtls;
                args.Certificate = certificate;
                args.ManagementUri = new Uri("https://127.0.0.1:0");
                args.ServerCertificate = DevelopmentCertificate.Shared;
            },
            cancellationToken);
        ListenPortPool.IntegrationTests.ReleasePort(topology.Uri.Port);
        var application = services.BuildNode();
        await SquirixServer.ApplicationHandle.StartWithRollbackAsync(
            application, static (node, token) => ServerHostingComposition.OpenStorageAsync(node.Services, token), cancellationToken);
        return application;
    }

    private static CatalogNodeIdentity Voter(ServerPeer peer, int disk) =>
        new(peer.NodeId, Id(disk), peer.InterNodeUri!, peer.Uri, new UriBuilder("rediss", peer.Uri.Host, ListenPortPool.IntegrationTests.AllocatePort()).Uri);

    private static Guid Id(int value) => new(value, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
}
