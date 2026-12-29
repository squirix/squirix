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
using Squirix.Testing.ServerHosting.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Testing.ServerHosting.Support.CatalogTestHost;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>Reads the public management view against real catalog and data elections.</summary>
public sealed partial class ClusterManagementTests : NodeIntegrationTestBase
{
    /// <summary>One unavailable voter remains assigned. Only the active catalog leader can confirm the map.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Timeout(90_000)]
    public async Task ReadsCommittedMapAndLocalReplicas(CancellationToken token)
    {
        ClusterNode[] nodes = [new("n1", GetNextHttpUri()), new("n2", GetNextHttpUri()), new("n3", GetNextHttpUri())];
        ClusterIdentity? identity = null;
        var peers = ClusterIdentity.CreatePeers(nodes, ref identity);
        using var owned = identity!;
        var manifest = RangeHostingManifest.Create(Id(501), [Voter(peers[0], 1), Voter(peers[1], 2), Voter(peers[2], 3)]);
        using var root = new TempDirectory("management-view");
        var path = Path.Join(root, "genesis.json");
        try
        {
            await File.WriteAllBytesAsync(path, JsonSerializer.SerializeToUtf8Bytes(manifest, CatalogGenesisJsonContext.Default.GenesisManifest), token);
            var first = await VoterHost.StartBoundVoterAsync(
                owned,
                (nodes[0], peers, 3, null),
                (path, Path.Join(root, "a")),
                token);
            await using var firstHandle = new SquirixServer.ApplicationHandle(first);
            await using var a = new SquirixServer(firstHandle);
            await ClusterReadChecks.VerifyStartupAsync(a, token);
            var second = await StartVoterAsync(owned, (nodes[1], peers), path, Path.Join(root, "b"), token);
            await using var secondHandle = new SquirixServer.ApplicationHandle(second);
            await using var b = new SquirixServer(secondHandle);
            var left = a.Cluster;
            var right = b.Cluster;
            var catalog = first.Services.Require<CatalogHostState>();
            await catalog.WaitUntilAsync(static state => state.Current?.Ranges is { Revision: > 0 }, TimeSpan.FromSeconds(40), TimeProvider.System, token);
            await second.Services.Require<CatalogHostState>().WaitUntilAsync(
                static state => state.Current?.Ranges is { Revision: > 0 },
                TimeSpan.FromSeconds(40),
                TimeProvider.System,
                token);
            await VerifyLocalAsync(left, manifest.Voters[0].Incarnation, token);
            await ClusterEventChecks.VerifyWatchLimitAsync(a.Cluster, firstHandle.Placement().Events.Log, token);
            var one = await left.GetConfirmedTopologyAsync(manifest.ClusterId, token);
            var two = await right.GetConfirmedTopologyAsync(manifest.ClusterId, token);
            var (leader, follower) = one.IsSuccess ? (one, two) : (two, one);
            await VerifyViewAsync(ClusterReadChecks.RequireTopology(leader), catalog.Current!);
            var metadata = (one.IsSuccess ? first : second).Services.Require<ReplicaGroupCommitters>().FindAuthorized(CatalogLogCommand.GroupId)!;
            await ClusterReadChecks.VerifyReadTenureAsync(metadata, leader, follower, token);
            var (survivor, stopped) = one.IsSuccess ? (a, b) : (b, a);
            await VerifySnapshotAsync(survivor.Cluster, stopped.Cluster, catalog.Current!, token);
            await VerifyPagesAsync(survivor.Cluster, token);
            await VerifyPlacementAsync(survivor, stopped, (one.IsSuccess ? firstHandle : secondHandle).Placement().Events, token);
            await ClusterEventChecks.VerifyWatchShutdownAsync(stopped, (one.IsSuccess ? secondHandle : firstHandle).Placement().Events, token);
            await VerifyIsolationAsync(survivor.Cluster, manifest.ClusterId, token);
        }
        finally
        {
            CatalogListenPorts.Return(ListenPortPool.IntegrationTests, nodes, manifest.Voters);
        }
    }

    private static async Task VerifyLocalAsync(Clustering.Cluster cluster, Guid incarnation, CancellationToken token)
    {
        var mismatch = await cluster.GetTopologyAsync(Id(502), token);
        _ = await Assert.That(mismatch.Status).IsEqualTo(ReadStatus.ClusterIdMismatch);
        _ = await Assert.That(mismatch.Topology).IsNull();
        var refused = await cluster.GetConfirmedTopologyAsync(Id(502), token);
        _ = await Assert.That(refused.Status).IsEqualTo(ReadStatus.ClusterIdMismatch);
        _ = await Assert.That(refused.Topology).IsNull();
        var local = await cluster.GetTopologyAsync(cancellationToken: token);
        var topology = ClusterReadChecks.RequireTopology(local);
        _ = await Assert.That(topology.ReportingNodeId).IsEqualTo("n1");
        _ = await Assert.That(topology.ReportingNodeIncarnation).IsEqualTo(incarnation);
    }

    private static async Task VerifyIsolationAsync(Clustering.Cluster cluster, Guid clusterId, CancellationToken token)
    {
        var confirmed = await cluster.GetConfirmedTopologyAsync(clusterId, token);
        _ = await Assert.That(confirmed.Status is ReadStatus.QuorumUnavailable or ReadStatus.NotCatalogLeader).IsTrue();
        _ = await Assert.That(confirmed.Topology).IsNull();
        var refused = await cluster.GetConfirmedSnapshotAsync(cancellationToken: token);
        _ = await Assert.That(refused.Status is ReadStatus.QuorumUnavailable or ReadStatus.NotCatalogLeader).IsTrue();
        _ = await Assert.That(refused.Snapshot).IsNull();
        var snapshot = await cluster.GetSnapshotAsync(cancellationToken: token);
        if (!snapshot.IsSuccess)
            throw new InvalidOperationException($"Local snapshot read failed with {snapshot.Status}.");

        _ = await Assert.That(snapshot.Snapshot.Topology.ClusterId).IsEqualTo(clusterId);
        _ = await Assert.That(snapshot.Snapshot.Placement).IsNotNull();
        var local = await cluster.GetTopologyAsync(cancellationToken: token);
        _ = await Assert.That(local.Status).IsEqualTo(ReadStatus.Success);
        var topology = ClusterReadChecks.RequireTopology(local);
        _ = await Assert.That(topology.Members.Length).IsEqualTo(3);
        _ = await Assert.That(topology.Ranges.Length).IsEqualTo(3);
    }

    private static async Task VerifyPagesAsync(Clustering.Cluster cluster, CancellationToken token)
    {
        _ = await Assert.That(cluster.Capabilities.SupportsDynamicCluster).IsTrue();
        var first = await cluster.GetRangesAsync(new PageQuery { Limit = 1 }, token);
        if (!first.IsSuccess)
            throw new InvalidOperationException($"Range page failed with {first.Status}.");

        _ = await Assert.That(first.IsConfirmed).IsFalse();
        _ = await Assert.That(first.Items.Count).IsEqualTo(1);
        _ = await Assert.That(first.Continuation).IsNotNull();
        var next = new PageQuery { Continuation = first.Continuation };
        var rest = await cluster.GetRangesAsync(next, token);
        if (!rest.IsSuccess)
            throw new InvalidOperationException($"Range continuation failed with {rest.Status}.");

        _ = await Assert.That(rest.CatalogRevision).IsEqualTo(first.CatalogRevision);
        _ = await Assert.That(rest.Items.Count).IsEqualTo(2);
        _ = await Assert.That(rest.Items[0].StartInclusive).IsEqualTo((ulong)first.Items[0].EndExclusive);
        _ = await Assert.That(rest.Items[1].EndExclusive).IsEqualTo((UInt128)1 << 64);
        _ = await Assert.That(rest.Continuation).IsNull();
        var invalid = await cluster.GetNodesAsync(next, token);
        _ = await Assert.That(invalid.Status).IsEqualTo(ReadStatus.InvalidPage);
        _ = await Assert.That(invalid.Items).IsNull();
        var stale = await cluster.GetRangesAsync(new PageQuery { ExpectedCatalogRevision = 0 }, token);
        _ = await Assert.That(stale.Status).IsEqualTo(ReadStatus.RevisionChanged);
        _ = await Assert.That(stale.Items).IsNull();
        var query = new PageQuery { ExpectedCatalogRevision = first.CatalogRevision, Confirmed = true, Limit = 500 };
        var nodes = await cluster.GetNodesAsync(query, token);
        var groups = await cluster.GetGroupsAsync(query, token);
        if (!nodes.IsSuccess || !groups.IsSuccess)
            throw new InvalidOperationException($"Pinned read failed with {nodes.Status} and {groups.Status}.");

        _ = await Assert.That(nodes.IsConfirmed).IsTrue();
        _ = await Assert.That(nodes.Items.Count).IsEqualTo(3);
        _ = await Assert.That(groups.Items.Count).IsEqualTo(4);
        _ = await Assert.That(groups.Items[0].GroupId).IsNull();
        _ = await Assert.That(groups.Continuation).IsNull();
    }

    private static async Task VerifySnapshotAsync(Clustering.Cluster leader, Clustering.Cluster follower, CatalogCheckpoint checkpoint, CancellationToken token)
    {
        var local = await follower.GetSnapshotAsync(checkpoint.ClusterId, token);
        if (!local.IsSuccess)
            throw new InvalidOperationException($"Local snapshot read failed with {local.Status}.");

        _ = await Assert.That(local.Snapshot.Topology.ClusterId).IsEqualTo(checkpoint.ClusterId);
        _ = await Assert.That(local.Snapshot.Topology.RangeMapRevision).IsNotNull();
        var localMismatch = await follower.GetSnapshotAsync(Id(502), token);
        _ = await Assert.That(localMismatch.Status).IsEqualTo(ReadStatus.ClusterIdMismatch);
        _ = await Assert.That(localMismatch.Snapshot).IsNull();
        var mismatch = await leader.GetConfirmedSnapshotAsync(Id(502), token);
        _ = await Assert.That(mismatch.Status).IsEqualTo(ReadStatus.ClusterIdMismatch);
        _ = await Assert.That(mismatch.Snapshot).IsNull();
        var rejected = await follower.GetConfirmedSnapshotAsync(checkpoint.ClusterId, token);
        _ = await Assert.That(rejected.Status).IsEqualTo(ReadStatus.NotCatalogLeader);
        _ = await Assert.That(rejected.IsSuccess).IsFalse();
        _ = await Assert.That(rejected.Snapshot).IsNull();
        var result = await leader.GetConfirmedSnapshotAsync(checkpoint.ClusterId, token);
        _ = await Assert.That(result.Status).IsEqualTo(ReadStatus.Success);
        if (!result.IsSuccess)
            throw new InvalidOperationException($"Confirmed snapshot read failed with {result.Status}.");

        await VerifyEncodingAsync(result);
        var snapshot = result.Snapshot;
        await VerifyViewAsync(snapshot.Topology, checkpoint);
        var metadata = checkpoint.Ranges!.Metadata;
        var request = new RebalanceRequest
        {
            ClusterId = snapshot.ClusterId,
            OperationId = Id(503),
            ExpectedCatalogRevision = snapshot.CatalogRevision,
            ExpectedPolicyRevision = snapshot.Placement.Policy.PolicyRevision,
        };
        _ = await Assert.That(request.ClusterId).IsEqualTo(checkpoint.ClusterId);
        _ = await Assert.That(request.ExpectedCatalogRevision).IsEqualTo(checkpoint.Revision);
        _ = await Assert.That(request.ExpectedPolicyRevision).IsEqualTo(metadata.Policy.Revision);
        _ = await Assert.That(snapshot.EventCursor).IsNotNullOrEmpty();
        _ = await Assert.That(snapshot.Placement.Policy.MaxConcurrentTransfers).IsEqualTo(metadata.Policy.Concurrency);
        _ = await Assert.That(snapshot.Placement.Budget!.Hosts.Length).IsEqualTo(3);
        _ = await Assert.That(snapshot.Placement.Budget.MaxDataGroups).IsEqualTo(metadata.Budget!.GroupLimit);
        _ = await Assert.That(snapshot.ActiveRangeChanges.IsEmpty).IsTrue();
        _ = await Assert.That(snapshot.PartialTransfers.IsEmpty).IsTrue();
    }

    private static async Task VerifyEncodingAsync(ConfirmedSnapshotResult result)
    {
        var encoded = JsonSerializer.SerializeToUtf8Bytes(result, ClusterPayload.Type<ConfirmedSnapshotResult>());
        using var document = JsonDocument.Parse(encoded);
        var wrapper = document.RootElement.GetProperty("Snapshot");
        _ = await Assert.That(wrapper.TryGetProperty("Placement", out _)).IsFalse();
        _ = await Assert.That(wrapper.TryGetProperty("Topology", out _)).IsFalse();
        var source = wrapper.GetProperty("Source");
        _ = await Assert.That(source.GetProperty("Topology").GetProperty("Members").GetArrayLength()).IsEqualTo(3);
        _ = await Assert.That(source.GetProperty("Placement").GetProperty("Budget").GetProperty("Hosts").GetArrayLength()).IsEqualTo(3);
    }

    private static async Task VerifyViewAsync(ConfirmedTopology view, CatalogCheckpoint checkpoint)
    {
        _ = await Assert.That(view.CatalogRevision).IsEqualTo(checkpoint.Revision);
        _ = await Assert.That(view.RangeMapRevision).IsEqualTo(checkpoint.Ranges!.Revision);
        _ = await Assert.That(view.ClusterId).IsEqualTo(checkpoint.ClusterId);
        _ = await Assert.That(view.Members.Length).IsEqualTo(3);
        _ = await Assert.That(view.Members[2].NodeId).IsEqualTo("n3");
        _ = await Assert.That(view.MetadataGroup.LocalReplica!.ConfirmedLeaderId).IsEqualTo(view.ReportingNodeId);
        _ = await Assert.That(view.DataGroups.Length).IsEqualTo(3);
        _ = await Assert.That(view.Ranges.Length).IsEqualTo(3);
        _ = await Assert.That(view.Ranges[^1].EndExclusive).IsEqualTo((UInt128)1 << 64);
        foreach (var group in view.DataGroups)
        {
            _ = await Assert.That(group.VoterIds.Length).IsEqualTo(3);
            _ = await Assert.That(group.LocalReplica!.CommitIndex).IsGreaterThan(0UL);
            _ = await Assert.That(group.LocalReplica.LastAppliedIndex).IsLessThanOrEqualTo(group.LocalReplica.CommitIndex);
        }

        for (var i = 0; i < view.Ranges.Length; i++)
        {
            var route = checkpoint.Ranges.Routes[i];
            _ = await Assert.That(view.Ranges[i].RangeId).IsEqualTo(route.Id);
            _ = await Assert.That(view.Ranges[i].OwnerGroupId).IsEqualTo(route.Owner);
            _ = await Assert.That(view.Ranges[i].OwnershipEpoch).IsEqualTo(route.Epoch);
        }
    }
}
