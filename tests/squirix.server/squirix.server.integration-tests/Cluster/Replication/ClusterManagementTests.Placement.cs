using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Clustering;
using Squirix.Server.Node.Services;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

public sealed partial class ClusterManagementTests
{
    private static async Task VerifyPlacementAsync(SquirixServer leader, SquirixServer follower, ClusterEventSource events, CancellationToken token)
    {
        var cluster = leader.Cluster;
        _ = await Assert.That(cluster.Capabilities.SupportsDynamicCluster).IsTrue();
        var snapshot = await cluster.GetSnapshotAsync(cancellationToken: token);
        _ = await Assert.That(snapshot.IsSuccess).IsTrue();
        var original = (await leader.Cluster.GetPlacementAsync(token)).Policy!;
        var request = Settings(original, 2345);
        var refused = await follower.Cluster.SetPlacementPolicyAsync(request, token);
        _ = await Assert.That(refused.Code).IsEqualTo(CommandCode.NotCatalogLeader);
        var invalid = await cluster.SetPlacementPolicyAsync(Settings(original, 0), token);
        _ = await Assert.That(invalid.Code).IsEqualTo(CommandCode.InvalidPolicy);
        var race = await Task.WhenAll(cluster.SetPlacementPolicyAsync(request, token), cluster.SetPlacementPolicyAsync(request, token));
        var (winner, loser) = race[0].IsSuccess ? (race[0], race[1]) : (race[1], race[0]);
        _ = await Assert.That(winner.Code).IsEqualTo(CommandCode.Applied);
        _ = await Assert.That(loser.Outcome).IsEqualTo(CommandOutcome.Rejected);
        _ = await Assert.That(loser.ChangeRevision).IsNull();
        var current = (await leader.Cluster.GetPlacementAsync(token)).Policy!;
        _ = await Assert.That(winner.ChangeRevision).IsEqualTo(current.PolicyRevision);
        await VerifyReplayAsync(events, snapshot.Snapshot!.EventCursor, current.PolicyRevision, token);
        _ = await Assert.That(current.LowThresholdBasisPoints).IsEqualTo(request.LowThresholdBasisPoints);
        var stale = await cluster.SetPlacementPolicyAsync(request, token);
        _ = await Assert.That(stale.Code).IsEqualTo(CommandCode.RevisionChanged);
        var unchanged = await cluster.SetPlacementPolicyAsync(Settings(current, current.LowThresholdBasisPoints), token);
        _ = await Assert.That(unchanged.Code).IsEqualTo(CommandCode.Unchanged);
        _ = await Assert.That(unchanged.ChangeRevision).IsNull();
        _ = await Assert.That(unchanged.CatalogRevision).IsEqualTo(current.CatalogRevision);
        var competing = await Task.WhenAll(cluster.SetPlacementPolicyAsync(Settings(current, 3210), token), cluster.SetPlacementPolicyAsync(Settings(current, 3456), token));
        _ = await Assert.That(competing[0].IsSuccess).IsNotEqualTo(competing[1].IsSuccess);
        var selected = (await leader.Cluster.GetPlacementAsync(token)).Policy!;
        _ = await Assert.That(selected.LowThresholdBasisPoints).IsEqualTo(competing[0].IsSuccess ? 3210 : 3456);
        await VerifyPauseAsync(leader, selected, token);
        await VerifyNodeLimitsAsync(cluster, token);
    }

    private static async Task VerifyNodeLimitsAsync(Clustering.Cluster cluster, CancellationToken token)
    {
        _ = await Assert.That(cluster.Capabilities.SupportsNodeLimits).IsTrue();
        var limits = await Assert.That((await cluster.GetNodeLimitsAsync("n1", token)).Limits).IsNotNull();
        _ = await Assert.That(limits.IsEnrolled).IsTrue();
        _ = await Assert.That(limits.MaxReplicas).IsEqualTo(64);
        limits.MaxReplicas = 63;
        var applied = await cluster.SetNodeLimitsAsync(limits, token);
        _ = await Assert.That(applied.Code).IsEqualTo(CommandCode.Applied);
        limits.MaxReplicas = 62;
        var stale = await cluster.SetNodeLimitsAsync(limits, token);
        _ = await Assert.That(stale.Code).IsEqualTo(CommandCode.RevisionChanged);
        var current = await Assert.That((await cluster.GetNodeLimitsAsync("n1", token)).Limits).IsNotNull();
        _ = await Assert.That(current.MaxReplicas).IsEqualTo(63);
        _ = await Assert.That(current.Incarnation).IsEqualTo(limits.Incarnation);
        _ = await Assert.That(current.CatalogRevision).IsEqualTo(applied.ChangeRevision!.Value);
        var unchanged = await cluster.SetNodeLimitsAsync(current, token);
        _ = await Assert.That(unchanged.Code).IsEqualTo(CommandCode.Unchanged);
    }

    private static async Task VerifyReplayAsync(ClusterEventSource events, string cursor, ulong revision, CancellationToken token)
    {
        var matching = 0;
        var log = events.Log;
        while (true)
        {
            var status = log.ReadNext(cursor, out var item);
            if (status == ClusterEventLog.ReadStatus.CaughtUp)
            {
                if (matching > 0)
                    break;

                await log.WaitForChangeAsync(cursor, token);
                continue;
            }

            _ = await Assert.That(status).IsEqualTo(ClusterEventLog.ReadStatus.Available);
            if (item!.Observation.Kind == EventKind.PolicyChanged && item.Observation.CatalogRevision == revision)
                matching++;

            cursor = item.Cursor;
        }

        _ = await Assert.That(matching).IsEqualTo(1);
        _ = await Assert.That(log.ReadNext(cursor, out _)).IsEqualTo(ClusterEventLog.ReadStatus.CaughtUp);
    }

    private static async Task VerifyPauseAsync(SquirixServer leader, PlacementPolicy current, CancellationToken token)
    {
        var pause = new PlacementRevision
        {
            ClusterId = current.ClusterId,
            ExpectedCatalogRevision = current.CatalogRevision,
            ExpectedPolicyRevision = current.PolicyRevision,
        };
        var paused = await leader.Cluster.PauseRebalancingAsync(pause, token);
        _ = await Assert.That(paused.Code).IsEqualTo(CommandCode.Applied);
        var policy = (await leader.Cluster.GetPlacementAsync(token)).Policy!;
        _ = await Assert.That(policy.IsPaused).IsTrue();
        _ = await Assert.That(policy.IsObserveOnly).IsTrue();
        _ = await Assert.That(policy.AllowsReplicaMoves).IsTrue();
        var resume = new PlacementRevision
        {
            ClusterId = policy.ClusterId,
            ExpectedCatalogRevision = policy.CatalogRevision,
            ExpectedPolicyRevision = policy.PolicyRevision,
        };
        var resumed = await leader.Cluster.ResumeRebalancingAsync(resume, token);
        _ = await Assert.That(resumed.Code).IsEqualTo(CommandCode.Applied);
        var final = (await leader.Cluster.GetPlacementAsync(token)).Policy!;
        _ = await Assert.That(final.IsPaused).IsFalse();
        _ = await Assert.That(final.IsObserveOnly).IsTrue();
        _ = await Assert.That(final.LowThresholdBasisPoints).IsEqualTo(current.LowThresholdBasisPoints);
        _ = await Assert.That(final.AllowsReplicaMoves).IsTrue();
        _ = await Assert.That(final.AllowsRangeMerges).IsFalse();
    }

    private static SetPlacementPolicyRequest Settings(PlacementPolicy policy, int low) => new()
    {
        ClusterId = policy.ClusterId,
        ExpectedCatalogRevision = policy.CatalogRevision,
        ExpectedPolicyRevision = policy.PolicyRevision,
        LowThresholdBasisPoints = low,
        HighThresholdBasisPoints = 8765,
        MaxConcurrentTransfers = 2,
        IsObserveOnly = true,
        IsPaused = false,
        AllowsLeaderTransfers = true,
        AllowsReplicaMoves = true,
        AllowsRangeTransfers = false,
        AllowsRangeSplits = true,
        AllowsRangeMerges = false,
    };
}
