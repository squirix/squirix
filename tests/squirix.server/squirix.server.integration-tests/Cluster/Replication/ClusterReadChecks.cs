using System;
using System.Threading;
using System.Threading.Tasks;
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
        _ = await Assert.That(local.IsCatalogConfirmed).IsFalse();
        _ = await Assert.That(local.CatalogRevision).IsNull();
        _ = await Assert.That(local.RangeMapRevision).IsNull();
        _ = await Assert.That(local.MetadataGroup).IsNull();
        _ = await Assert.That(local.DataGroups.IsEmpty).IsTrue();
        _ = await Assert.That(local.Ranges.IsEmpty).IsTrue();
        var confirmed = await cluster.GetTopologyAsync(new ClusterTopologyQuery { RequireCatalogQuorum = true }, token);
        _ = await Assert.That(confirmed.Status).IsEqualTo(ClusterReadStatus.CatalogNotReady);
        _ = await Assert.That(confirmed.Topology).IsNull();
    }

    internal static async Task VerifyReadTenureAsync(ReplicaGroupCommitter metadata, ClusterTopologyResult leader, ClusterTopologyResult follower, CancellationToken token)
    {
        _ = await Assert.That(follower.Status).IsEqualTo(ClusterReadStatus.NotCatalogLeader);
        _ = await Assert.That(follower.IsSuccess).IsFalse();
        _ = await Assert.That(follower.Topology).IsNull();
        _ = await Assert.That(leader.Status).IsEqualTo(ClusterReadStatus.Success);
        var tenure = metadata.Tenure!;
        await metadata.ConfirmReadAsync(token);
        using var replacement = new ReplicaLeaderTenure(tenure.Term, new ReplicaDriverLease());
        _ = await Assert.That(tenure.ConfirmsRead(tenure.Term, metadata.Tenure)).IsTrue();
        _ = await Assert.That(tenure.ConfirmsRead(tenure.Term, replacement)).IsFalse();
        _ = await Assert.That(tenure.ConfirmsRead(tenure.Term + 1, metadata.Tenure)).IsFalse();
        _ = await Assert.That(tenure.ConfirmsRead(0, metadata.Tenure)).IsFalse();
    }
}
