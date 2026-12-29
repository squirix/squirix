using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Clustering;
using Squirix.Server.Node.Services;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

internal static class ClusterReadChecks
{
    internal static async Task VerifyStartupAsync(SquirixServer server, CancellationToken token)
    {
        var cluster = server.Cluster;
        _ = await Assert.That(ReferenceEquals(cluster, server.Cluster)).IsTrue();
        var result = await cluster.GetTopologyAsync(cancellationToken: token);
        if (!result.IsSuccess)
            throw new InvalidOperationException($"Local startup read failed with {result.Status}.");

        var local = result.Topology;
        _ = await Assert.That(local.ReportingNodeId).IsEqualTo("n1");
        _ = await Assert.That(local.CatalogRevision).IsNull();
        _ = await Assert.That(local.RangeMapRevision).IsNull();
        _ = await Assert.That(local.MetadataGroup).IsNull();
        _ = await Assert.That(local.DataGroups.IsEmpty).IsTrue();
        _ = await Assert.That(local.Ranges.IsEmpty).IsTrue();
        var confirmed = await cluster.GetConfirmedTopologyAsync(cancellationToken: token);
        _ = await Assert.That(confirmed.Status).IsEqualTo(ReadStatus.CatalogNotReady);
        _ = await Assert.That(confirmed.Topology).IsNull();
        var snapshot = await cluster.GetSnapshotAsync(cancellationToken: token);
        if (!snapshot.IsSuccess)
            throw new InvalidOperationException($"Local snapshot failed with {snapshot.Status}.");

        _ = await Assert.That(snapshot.Snapshot.Placement).IsNull();
        _ = await Assert.That(snapshot.Snapshot.Topology.CatalogRevision).IsNull();
        var unavailable = await cluster.GetConfirmedSnapshotAsync(cancellationToken: token);
        _ = await Assert.That(unavailable.Status).IsEqualTo(ReadStatus.CatalogNotReady);
        _ = await Assert.That(unavailable.IsSuccess).IsFalse();
        _ = await Assert.That(unavailable.Snapshot).IsNull();
    }

    internal static Topology RequireTopology(TopologyResult result) =>
        result.IsSuccess ? result.Topology : throw new InvalidOperationException($"Topology read failed with {result.Status}.");

    internal static ConfirmedTopology RequireTopology(ConfirmedTopologyResult result) =>
        result.IsSuccess ? result.Topology : throw new InvalidOperationException($"Confirmed topology read failed with {result.Status}.");

    internal static async Task VerifyReadTenureAsync(ReplicaGroupCommitter metadata, ConfirmedTopologyResult leader, ConfirmedTopologyResult follower, CancellationToken token)
    {
        _ = await Assert.That(follower.Status).IsEqualTo(ReadStatus.NotCatalogLeader);
        _ = await Assert.That(follower.IsSuccess).IsFalse();
        _ = await Assert.That(follower.Topology).IsNull();
        _ = await Assert.That(leader.Status).IsEqualTo(ReadStatus.Success);
        var tenure = metadata.Tenure!;
        await metadata.ConfirmReadAsync(token);
        using var replacement = new ReplicaLeaderTenure(tenure.Term, new ReplicaDriverLease());
        _ = await Assert.That(tenure.ConfirmsRead(tenure.Term, metadata.Tenure)).IsTrue();
        _ = await Assert.That(tenure.ConfirmsRead(tenure.Term, replacement)).IsFalse();
        _ = await Assert.That(tenure.ConfirmsRead(tenure.Term + 1, metadata.Tenure)).IsFalse();
        _ = await Assert.That(tenure.ConfirmsRead(0, metadata.Tenure)).IsFalse();
    }
}
