using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Node.Services;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

public sealed partial class ClusterManagementTests
{
    private static async Task VerifyPlacementAsync(SquirixServer leader, SquirixServer follower, ClusterEventSource events, CancellationToken token)
    {
        var cluster = leader.Cluster;
        _ = await Assert.That(cluster.Capabilities.SupportsPlacementChanges).IsTrue();
        var snapshot = await cluster.GetSnapshotAsync(cancellationToken: token);
        _ = await Assert.That(snapshot.IsSuccess).IsTrue();
        var original = await leader.ReadPlacementAsync(token);
        var request = Settings(original, 2345);
        var refused = await follower.Cluster.ApplyPlacementAsync(request, token);
        _ = await Assert.That(refused.Code).IsEqualTo(ClusterCommandCode.NotCatalogLeader);
        var invalid = await cluster.ApplyPlacementAsync(Settings(original, 0), token);
        _ = await Assert.That(invalid.Code).IsEqualTo(ClusterCommandCode.InvalidPolicy);
        var race = await Task.WhenAll(cluster.ApplyPlacementAsync(request, token), cluster.ApplyPlacementAsync(request, token));
        var (winner, loser) = race[0].IsSuccess ? (race[0], race[1]) : (race[1], race[0]);
        _ = await Assert.That(winner.Code).IsEqualTo(ClusterCommandCode.Applied);
        _ = await Assert.That(loser.Outcome).IsEqualTo(ClusterCommandOutcome.Rejected);
        _ = await Assert.That(loser.ChangeRevision).IsNull();
        var current = await leader.ReadPlacementAsync(token);
        _ = await Assert.That(winner.ChangeRevision).IsEqualTo(current.PolicyRevision);
        await VerifyReplayAsync(events, snapshot.Snapshot!.EventCursor, current.PolicyRevision);
        _ = await Assert.That(current.Low).IsEqualTo(request.LowThresholdBasisPoints);
        var stale = await cluster.ApplyPlacementAsync(request, token);
        _ = await Assert.That(stale.Code).IsEqualTo(ClusterCommandCode.RevisionChanged);
        var unchanged = await cluster.ApplyPlacementAsync(Settings(current, current.Low), token);
        _ = await Assert.That(unchanged.Code).IsEqualTo(ClusterCommandCode.Unchanged);
        _ = await Assert.That(unchanged.ChangeRevision).IsNull();
        _ = await Assert.That(unchanged.CatalogRevision).IsEqualTo(current.CatalogRevision);
        var competing = await Task.WhenAll(cluster.ApplyPlacementAsync(Settings(current, 3210), token), cluster.ApplyPlacementAsync(Settings(current, 3456), token));
        _ = await Assert.That(competing[0].IsSuccess).IsNotEqualTo(competing[1].IsSuccess);
        var selected = await leader.ReadPlacementAsync(token);
        _ = await Assert.That(selected.Low).IsEqualTo(competing[0].IsSuccess ? 3210 : 3456);
        await VerifyPauseAsync(leader, selected, token);
    }

    private static async Task VerifyReplayAsync(ClusterEventSource events, string cursor, ulong revision)
    {
        events.Sample();
        events.Sample();
        var matching = 0;
        var log = events.Log;
        while (log.ReadNext(cursor, out var item) == ClusterEventLog.ReadStatus.Available)
        {
            if (item!.Observation.Kind == ClusterEventKind.PolicyChanged && item.Observation.CatalogRevision == revision)
                matching++;

            cursor = item.Cursor;
        }

        _ = await Assert.That(matching).IsEqualTo(1);
        _ = await Assert.That(log.ReadNext(cursor, out _)).IsEqualTo(ClusterEventLog.ReadStatus.CaughtUp);
    }

    private static async Task VerifyPauseAsync(SquirixServer leader, PlacementPolicy current, CancellationToken token)
    {
        var pause = new PauseRebalancingRequest
        {
            ClusterId = current.ClusterId,
            ExpectedCatalogRevision = current.CatalogRevision,
            ExpectedPolicyRevision = current.PolicyRevision,
        };
        var paused = await leader.Cluster.PauseRebalancingAsync(pause, token);
        _ = await Assert.That(paused.Code).IsEqualTo(ClusterCommandCode.Applied);
        var policy = await leader.ReadPlacementAsync(token);
        _ = await Assert.That(policy.Paused).IsTrue();
        _ = await Assert.That(policy.ObserveOnly).IsTrue();
        _ = await Assert.That(policy.Replica).IsTrue();
        var resume = new ResumeRebalancingRequest
        {
            ClusterId = policy.ClusterId,
            ExpectedCatalogRevision = policy.CatalogRevision,
            ExpectedPolicyRevision = policy.PolicyRevision,
        };
        var resumed = await leader.Cluster.ResumeRebalancingAsync(resume, token);
        _ = await Assert.That(resumed.Code).IsEqualTo(ClusterCommandCode.Applied);
        var final = await leader.ReadPlacementAsync(token);
        _ = await Assert.That(final.Paused).IsFalse();
        _ = await Assert.That(final.ObserveOnly).IsTrue();
        _ = await Assert.That(final.Low).IsEqualTo(current.Low);
        _ = await Assert.That(final.Replica).IsTrue();
        _ = await Assert.That(final.Merge).IsFalse();
    }

    private static ApplyPlacementRequest Settings(PlacementPolicy policy, int low) => new()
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
