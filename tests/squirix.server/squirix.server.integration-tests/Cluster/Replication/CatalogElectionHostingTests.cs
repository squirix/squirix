using System;
using System.Collections.Generic;
using System.IO;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Cluster.Transport;
using Squirix.Server.Composition;
using Squirix.Server.Core;
using Squirix.Server.IntegrationTests.Support;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Observability;
using Squirix.Server.Node.Replication;
using Squirix.Server.Serialization.Wire;
using Squirix.Server.Storage;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Hosting;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.TestKit.Mtls;
using Squirix.Server.TestKit.Networking;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Cache;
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
        ClusterNode[] nodes =
        [
            new("n1", GetNextHttpUri()),
            new("n2", GetNextHttpUri()),
            new("n3", GetNextHttpUri()),
            new("n4", GetNextHttpUri()),
        ];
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
        _ = await Assert.That(first.Services.Require<ReplicaGroupRegistry>().GroupIds.Count).IsEqualTo(1);
        var checks = await first.Services.Require<ReadinessMonitor>().CheckAsync(cancellationToken);
        var catalogCheck = Array.Find(checks, static check => string.Equals(check.Name, "catalog_map", StringComparison.Ordinal));
        _ = await Assert.That(catalogCheck).IsEqualTo(("catalog_map", ReadinessResult.Unhealthy("The metadata group has not committed a serving slot map.")));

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
        _ = await Assert.That(left.Genesis!.Digest).IsEqualTo(right.Genesis!.Digest);
        await (left, right).WaitUntilAsync(
            static pair => pair.left.State!.Current?.Slots != null && pair.right.State!.Current?.Slots != null,
            TimeSpan.FromSeconds(40),
            TimeProvider.System,
            cancellationToken);

        var slots = left.State.Current.Slots!;
        _ = await Assert.That(slots.Revision).IsEqualTo(right.State.Current.Slots!.Revision);
        _ = await Assert.That(slots.Ranges.AsSpan().SequenceEqual(right.State.Current.Slots.Ranges.AsSpan())).IsTrue();
        _ = await Assert.That(slots.Ranges.Length).IsEqualTo(3);
        _ = await Assert.That(first.Services.Require<ReplicaGroupRegistry>().GroupIds.Count).IsEqualTo(4);
        await VerifyFirstWriteAsync((first, second), (nodes[0].Uri, nodes[1].Uri), cancellationToken);
        await VerifyJoinAsync(identity, (first, second), peers, left.Genesis.Manifest.ClusterId, cancellationToken);
        await VerifyExpansionAsync((first, second), slots.Revision, cancellationToken);
        return left.State.Current.Membership!.Revision;
    }

    private static async Task VerifyFirstWriteAsync(
        (ServerApplication First, ServerApplication Second) hosts, (Uri First, Uri Second) native, CancellationToken cancellationToken)
    {
        const string cache = "default";
        const string key = "initial{catalog}";
        const string expected = "catalog-ready";
        var group = hosts.First.Services.Require<INodeLocator>().GetOwner(cache, key);
        var first = hosts.First.Services.Require<IGroupLeaderTable>();
        var second = hosts.Second.Services.Require<IGroupLeaderTable>();
        await (first, second, group).WaitUntilAsync(
            static state => state.first.HasLocalAuthority(state.group, out _) || state.second.HasLocalAuthority(state.group, out _),
            cancellationToken);

        using var channel = CreateBinaryChannel(first.HasLocalAuthority(group, out _) ? native.First : native.Second);
        var client = new CacheWireClient(channel);
        _ = await client.SetEntryAsync(
            new SetEntryAsyncRequest
            {
                OperationId = RpcOperationIdentity.New(),
                CacheName = cache,
                Key = key,
                Entry = new NodeCacheEntry<object?> { Value = expected, Version = 1 }.MapToWire(),
            },
            cancellationToken: cancellationToken);
        var response = await client.GetValueAsync(new GetValueAsyncRequest { CacheName = cache, Key = key }, cancellationToken: cancellationToken);
        _ = await Assert.That(response.Found).IsTrue();
        _ = await Assert.That(response.Value!.StringValue).IsEqualTo(expected);
    }

    private static async Task VerifyJoinAsync(
        ClusterIdentity identity, (ServerApplication First, ServerApplication Second) hosts, ServerPeer[] peers, Guid cluster, CancellationToken cancellationToken)
    {
        var candidate = peers[3];
        var (_, _, certificate) = await ClusterIdentity.ResolveForNodeAsync(identity, new TopologyOptions(peers) { NodeId = candidate.NodeId, Uri = candidate.Uri }, cancellationToken);
        using var material = certificate!;
        var verifier = new PeerHandshakeVerifier(material.PeerChains!, TimeProvider.System, NullLogger.Instance);
        var first = hosts.First.Services.Require<IGroupLeaderTable>();
        var target = first.HasLocalAuthority(CatalogLogCommand.GroupId, out _) ? peers[0] : peers[1];
        var seed = (target.NodeId, target.InterNodeUri!);
        using var directory = new TempDirectory("catalog-candidate-identity");
        using var directoryLock = DataDirectoryLock.Acquire(directory);
        var store = new CatalogJoinStore(directory);
        var identityToJoin = Voter(candidate, 4) with { Incarnation = Guid.Empty };
        var request = await store.PrepareAsync(cluster, identityToJoin, cancellationToken);
        _ = await Assert.That(await CatalogSeedClient.RespondsToPeerPingAsync(seed, material, verifier, cancellationToken)).IsFalse();

        var mismatch = request with { Node = request.Node with { NodeId = "n5" } };
        var refused = await CatalogSeedClient.JoinAsync(seed, mismatch, material, verifier, cancellationToken);
        _ = await Assert.That(refused.Status).IsEqualTo(CatalogJoinStatus.Rejected);
        _ = await Assert.That(refused.Admission).IsNull();

        var accepted = await CatalogSeedClient.JoinAsync(seed, request, material, verifier, cancellationToken);
        var repeated = await CatalogSeedClient.JoinAsync(seed, request, material, verifier, cancellationToken);
        _ = await Assert.That(accepted.Status).IsEqualTo(CatalogJoinStatus.Accepted);
        _ = await Assert.That(accepted.Admission!.Node.NodeId).IsEqualTo(candidate.NodeId);
        _ = await Assert.That(repeated.Admission).IsEqualTo(accepted.Admission);
        var receipt = await store.CompleteAsync(repeated, cancellationToken);
        var recovered = await new CatalogJoinStore(directory).ReadReceiptAsync(cancellationToken);
        _ = await Assert.That(recovered!.Admission).IsEqualTo(receipt.Admission);
        _ = await Assert.That(await CatalogSeedClient.RespondsToPeerPingAsync(seed, material, verifier, cancellationToken)).IsTrue();
        await hosts.First.Services.Require<CatalogHostState>().WaitUntilAsync(
            static catalog => catalog.State!.Current?.Membership?.Contains("n4") == true,
            cancellationToken);
        _ = await Assert.That(hosts.First.Services.Require<CatalogHostState>().State!.Current!.Membership!.Contains("n5")).IsFalse();
    }

    private static async Task VerifyExpansionAsync(
        (ServerApplication First, ServerApplication Second) hosts, ulong currentSlotRevision, CancellationToken cancellationToken)
    {
        var first = hosts.First.Services.Require<CatalogHostState>();
        var second = hosts.Second.Services.Require<CatalogHostState>();
        var candidate = CatalogInitialPlacement.GroupIdFor(first.Genesis!.Manifest.ClusterId, "n4");
        var firstGroups = hosts.First.Services.Require<ReplicaGroupRegistry>();
        var secondGroups = hosts.Second.Services.Require<ReplicaGroupRegistry>();
        var storageId = candidate.ToString("N");
        await (firstGroups, secondGroups, storageId).WaitUntilAsync(
            static state => state.firstGroups.TryGetLog(state.storageId, out _) && state.secondGroups.TryGetLog(state.storageId, out _),
            cancellationToken);

        var placed = first.State!.Current!.Groups!.FindPlan(candidate)!;
        var replicated = second.State!.Current!.Groups!.FindPlan(candidate)!;
        _ = await Assert.That(placed.PreferredLeader).IsEqualTo("n4");
        _ = await Assert.That(placed.Voters.Length).IsEqualTo(3);
        var voters = new HashSet<string>(placed.Voters, StringComparer.Ordinal);
        _ = await Assert.That(voters.Count).IsEqualTo(3);
        _ = await Assert.That(voters.Contains("n4")).IsTrue();
        _ = await Assert.That(placed.Voters.AsSpan().SequenceEqual(replicated.Voters.AsSpan())).IsTrue();
        _ = await Assert.That(hosts.First.Services.Require<IServerClientPool>().ForNode("n4")).IsNotNull();
        _ = await Assert.That(hosts.Second.Services.Require<IServerClientPool>().ForNode("n4")).IsNotNull();
        _ = await Assert.That(first.State.Current.Slots!.Revision).IsEqualTo(currentSlotRevision);
        _ = await Assert.That(second.State.Current.Slots!.Revision).IsEqualTo(currentSlotRevision);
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
