using System;
using System.IO;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server;
using Squirix.Server.Clustering;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Composition;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Replication;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Replication;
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

/// <summary>Replaces a physical metadata voter and recovers the resulting quorum from its volumes.</summary>
public sealed class CatalogMetadataReplacementHostingTests : NodeIntegrationTestBase
{
    /// <summary>The admitted metadata learner becomes necessary for real commits and restarts without a seed.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    [Timeout(120_000)]
    public async Task ReplacedMetadataQuorumRestartsSeedless(CancellationToken token)
    {
        ClusterNode[] nodes = [new("n1", GetNextHttpUri()), new("n2", GetNextHttpUri()), new("n3", GetNextHttpUri()), new("n4", GetNextHttpUri())];
        ClusterIdentity? identity = null;
        var peers = ClusterIdentity.CreatePeers(nodes, ref identity);
        using var owned = identity!;
        using var root = new TempDirectory("catalog-metadata-voter-replacement");
        var manifest = RangeHostingManifest.Create(Guid.NewGuid(), [Voter(peers[0], 1), Voter(peers[1], 2), Voter(peers[2], 3)]);
        var path = Path.Join(root, "genesis.json");
        var replacement = new MetadataReplacementOptions { OperationId = Guid.NewGuid(), CandidateNodeId = "n4", ReplacedNodeId = "n3" };
        var candidateNode = Voter(peers[3], 4);
        var joining = new JoinOptions
        {
            PeerAddress = candidateNode.PeerAddress,
            NativeAddress = candidateNode.NativeAddress,
            RespAddress = candidateNode.RespAddress,
            Seeds = [new SquirixServerPeerOptions { NodeId = peers[0].NodeId, Uri = peers[0].InterNodeUri! }],
        };

        try
        {
            await File.WriteAllBytesAsync(path, JsonSerializer.SerializeToUtf8Bytes(manifest, CatalogGenesisJsonContext.Default.GenesisManifest), token);
            var started = await VoterHost.StartVotersAsync(
                StartVoterAsync(owned, (nodes[0], peers), path, Path.Join(root, "a"), token, configuration: (null, replacement, null, null)),
                StartVoterAsync(owned, (nodes[1], peers), path, Path.Join(root, "b"), token, configuration: (null, replacement, null, null)),
                StartVoterAsync(owned, (nodes[2], peers), path, Path.Join(root, "c"), token, configuration: (null, replacement, null, null)));
            await using var first = started[0];
            await using var second = started[1];
            await using var third = started[2];
            await first.Services.Require<CatalogHostState>().WaitUntilAsync(
                static catalog => catalog.Current?.Ranges is { Revision: > 0 },
                TimeSpan.FromSeconds(40),
                TimeProvider.System,
                token);
            var retired = third.Services.Require<ReplicaGroupRegistry>();
            _ = await Assert.That(retired.TryGetLog(CatalogLogCommand.GroupId, out var retiredLog)).IsTrue();
            await using var candidate = await StartVoterAsync(owned, (nodes[3], peers), null, Path.Join(root, "d"), token, (joining, manifest.ClusterId));
            var finalized = await WaitForReplacementAsync(candidate, replacement.OperationId, token);
            await WaitForRetiredLogAsync(retired, retiredLog!, token);
            await VerifyRetiredNodeDataAsync(nodes[2].Uri, token);
            await second.DisposeAsync();
            var advanced = await VerifyQuorumAsync((first, candidate), manifest, finalized, token);
            await VerifyMirroredRevisionAsync(third, advanced, token);
            await third.DisposeAsync();
            await using var retiredRestart = await StartVoterAsync(owned, (nodes[2], peers), null, Path.Join(root, "c"), token);
            _ = await Assert.That(retiredRestart.Services.Require<ReplicaGroupRegistry>().TryGetLog(CatalogLogCommand.GroupId, out _)).IsFalse();

            await first.DisposeAsync();
            await candidate.DisposeAsync();
            await using var restored = await StartVoterAsync(owned, (nodes[0], peers), null, Path.Join(root, "a"), token);
            await using var restoredCandidate = await StartVoterAsync(owned, (nodes[3], peers), null, Path.Join(root, "d"), token, (null, manifest.ClusterId));
            _ = await VerifyQuorumAsync((restored, restoredCandidate), manifest, advanced, token);
        }
        finally
        {
            CatalogListenPorts.Return(ListenPortPool.IntegrationTests, nodes, manifest.Voters, candidateNode);
        }
    }

    private static async Task VerifyMirroredRevisionAsync(ServerApplication retired, ulong revision, CancellationToken token)
    {
        var mirror = retired.Services.Require<CatalogHostState>();
        await (Mirror: mirror, Revision: revision).WaitUntilAsync(static state => state.Mirror.Current?.Revision >= state.Revision, token);
        _ = await Assert.That(mirror.Current!.Membership!.Contains("n3")).IsTrue();
    }

    private static async Task<ulong> VerifyQuorumAsync(
        (ServerApplication Original, ServerApplication Candidate) hosts,
        GenesisManifest manifest,
        ulong after,
        CancellationToken token)
    {
        var original = hosts.Original.Services.Require<ReplicaGroupCommitters>();
        var candidate = hosts.Candidate.Services.Require<ReplicaGroupCommitters>();
        ReplicaGroupCommitter? leader = null;
        await (original, candidate).WaitUntilAsync(
            pair =>
            {
                leader = pair.original.FindAuthorized(CatalogLogCommand.GroupId) ?? pair.candidate.FindAuthorized(CatalogLogCommand.GroupId);
                return leader != null;
            },
            token);
        var command = new CatalogLogCommand(
            CatalogLogCommand.RangeVersion,
            manifest.ClusterId,
            0,
            0,
            CatalogOperation.Genesis,
            CatalogGenesisStore.ComputeDigest(manifest),
            null,
            null);
        var committed = await leader!.CommitCatalogAsync(command, token);
        _ = await Assert.That(committed.Revision).IsGreaterThan(after);
        var catalog = hosts.Candidate.Services.Require<CatalogHostState>();
        await (Catalog: catalog, committed.Revision).WaitUntilAsync(static state => state.Catalog.State?.Current?.Revision >= state.Revision, token);
        return committed.Revision;
    }

    private static async Task VerifyRetiredNodeDataAsync(Uri native, CancellationToken token)
    {
        using var channel = CreateBinaryChannel(native);
        await VerifyWriteAsync(new CacheWireClient(channel), "{dynamic-join-steady-2}retired-metadata", token);
    }

    private static async Task<ulong> WaitForReplacementAsync(ServerApplication candidate, Guid operation, CancellationToken token)
    {
        var host = candidate.Services.Require<CatalogHostState>();
        await (Host: host, Operation: operation).WaitUntilAsync(
            static state => state.Host.State?.Current?.MetadataLearners is { IsEmpty: false } changes && changes[^1].Promotion?.OperationId == state.Operation,
            TimeSpan.FromSeconds(55),
            TimeProvider.System,
            token);
        var current = host.State!.Current!;
        _ = await Assert.That(current.MetadataVoting!.Voters.AsSpan().SequenceEqual(["n1", "n2", "n4"])).IsTrue();
        var registry = candidate.Services.Require<ReplicaGroupRegistry>();
        _ = await Assert.That(registry.TryGetLog(CatalogLogCommand.GroupId, out var log)).IsTrue();
        var copy = await log!.GetStatusAsync(token);
        _ = await Assert.That(copy.VotingConfiguration!.CanVote("n4")).IsTrue();
        _ = await Assert.That(copy.VotingConfiguration.CanVote("n3")).IsFalse();
        _ = await Assert.That(copy.CommitIndex).IsGreaterThanOrEqualTo(current.MetadataVoting.Index);
        return current.Revision;
    }

    private static Task WaitForRetiredLogAsync(ReplicaGroupRegistry registry, IFollowerLog log, CancellationToken token) => (Registry: registry, Log: log).WaitUntilAsync(
        static state => state.Log.IsDisposed && !state.Registry.TryGetLog(CatalogLogCommand.GroupId, out _),
        TimeSpan.FromSeconds(12),
        TimeProvider.System,
        token);
}
