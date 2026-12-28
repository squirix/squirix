using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Core;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Hosting;
using Squirix.Server.TestKit.Networking;
using Squirix.Server.TestKit.Replication;
using Squirix.Testing.ServerHosting.Cluster.Replication;
using Squirix.Testing.ServerHosting.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.ChaosTests.Cluster.Replication;

/// <summary>Checks log compaction during member loss and repair.</summary>
public sealed class GroupLogCompactionTests : GroupLogCompactionFixture
{
    /// <summary>Below the retention limit a follower that misses committed entries blocks the compaction: the owner keeps every entry it may still need.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    public async Task DownFollowerBlocksCompaction(CancellationToken cancellationToken)
    {
        await using var cluster = await StartClusterAsync("node-a", "node-b", "node-c", Options("group-log-follower-down", true, ManualMaintenanceInterval), cancellationToken);
        var owner = cluster[OwnerId];
        await ReplicaGroupFollowers.AwaitVerifiedAsync(owner, cancellationToken);
        await cluster.StopNodeAsync("node-c");
        _ = await OverwriteAsync(owner, [], Threshold * 3, cancellationToken);

        var outcome = await ReplicaNodeCommitters.OwnCommitter(owner).CompactOwnedLogAsync(
            new ReplicaLogCompactionPolicy(long.MaxValue, Threshold),
            owner.GetRequiredService<IJournalCoordinator>(),
            cancellationToken);
        var retention = await OwnerLog(owner).GetRetentionAsync(cancellationToken);

        _ = await Assert.That(outcome == ReplicaLogCompactionOutcome.FollowerBehind || outcome == ReplicaLogCompactionOutcome.FollowerNotReady).IsTrue()
                        .Because($"A follower that misses entries must block the compaction; outcome: {outcome}.");
        _ = await Assert.That(retention.SnapshotIndex).IsEqualTo(0UL);
        _ = await Assert.That(retention.RetainedEntries >= Threshold * 3).IsTrue();
    }

    /// <summary>A follower cut off from the owner by a network partition is caught up and admitted again once the partition heals, and the compaction resumes.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    public async Task IsolatedFollowerRejoinsAndCompacts(CancellationToken cancellationToken)
    {
        await using var fabric = new PartitionFabric();
        await using var cluster = await StartClusterAsync(
            "node-a",
            "node-b",
            "node-c",
            Options("group-log-follower-isolated", true, ManualMaintenanceInterval, fabric),
            cancellationToken);
        var owner = cluster[OwnerId];
        await ReplicaGroupFollowers.AwaitVerifiedAsync(owner, cancellationToken);
        await fabric.IsolateAsync("node-c");
        _ = await OverwriteAsync(owner, [], Threshold * 3, cancellationToken);

        var log = OwnerLog(owner);
        var refused = await CompactOnceAsync(owner, cancellationToken);
        _ = await Assert.That(refused is ReplicaLogCompactionOutcome.FollowerBehind or ReplicaLogCompactionOutcome.FollowerNotReady).IsTrue();
        _ = await Assert.That((await log.GetRetentionAsync(cancellationToken)).SnapshotIndex).IsEqualTo(0UL);
        var before = (await log.GetStatusAsync(cancellationToken)).CommitIndex;
        _ = await OverwriteAsync(owner, [], Threshold, cancellationToken);
        _ = await Assert.That((await log.GetStatusAsync(cancellationToken)).CommitIndex).IsEqualTo(before + Threshold);

        fabric.HealAll();
        var writing = OverwriteAsync(owner, [], Threshold * 12, cancellationToken);
        await Task.WhenAll(writing, CompactAsync(owner, cancellationToken));

        await ReplicaGroupFollowers.AwaitCaughtUpAsync(owner, OwnerId, [("node-c", cluster["node-c"])], cancellationToken);
        _ = await Assert.That((await OwnerLog(owner).GetRetentionAsync(cancellationToken)).SnapshotIndex > 0).IsTrue();
    }

    /// <summary>
    /// A restarted owner recovers from its log compacted by the production maintenance step: the last value is readable, the next write lands right after the log, and a
    /// retry of an operation the snapshot covers replays its outcome without appending.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    public async Task LeaderRecoversAfterProductionCompaction(CancellationToken cancellationToken)
    {
        const string scope = "group-log-recovery";
        const int overwrites = 40;
        await using var cluster = await StartClusterAsync("node-a", "node-b", "node-c", Options(scope, true, ManualMaintenanceInterval), cancellationToken);
        await ReplicaGroupFollowers.AwaitVerifiedAsync(cluster[OwnerId], cancellationToken);
        var operations = await OverwriteAsync(cluster[OwnerId], Followers(cluster), overwrites, cancellationToken);
        var owner = cluster[OwnerId];
        await CompactAsync(owner, cancellationToken);
        var ownerLog = OwnerLog(owner);
        var compacted = await ownerLog.GetStatusAsync(cancellationToken);
        var compactedRetention = await ownerLog.GetRetentionAsync(cancellationToken);
        var fileBytes = new FileInfo(GroupLogFile.ActivePath(owner.DataDir, OwnerId)).Length;
        _ = await Assert.That(fileBytes).IsEqualTo(compactedRetention.LogBytes);

        var ownerKey = owner.FindKeyOwnedBy(CacheName, OwnerId);
        await owner.GetCache<StoredValue>(CacheName).SetEntryAsync(operations[1], new CacheKey(CacheName, ownerKey), Entry(2), cancellationToken);
        _ = await Assert.That((await ownerLog.GetStatusAsync(cancellationToken)).LastLogIndex).IsEqualTo(compacted.LastLogIndex);

        await cluster.StopNodeAsync(OwnerId);
        var restarted = await cluster.StartNodeAsync(OwnerId, Options(scope, false, ManualMaintenanceInterval), cancellationToken);
        var log = OwnerLog(restarted);
        var key = restarted.FindKeyOwnedBy(CacheName, OwnerId);
        await VerifyAsync(cluster, restarted, cancellationToken);
        var read = await restarted.GetCache<StoredValue>(CacheName).GetValueAsync(new CacheKey(CacheName, key), cancellationToken);
        var before = await log.GetStatusAsync(cancellationToken);
        var retention = await log.GetRetentionAsync(cancellationToken);

        // The retry takes the path of the original write, which reaches the group idempotency state the snapshot restored. The first
        // write found the key absent and went through as a conditional add, so the retried write is the second, a plain set.
        var cache = restarted.GetCache<StoredValue>(CacheName);
        await cache.SetEntryAsync(operations[1], new CacheKey(CacheName, key), Entry(2), cancellationToken);
        var retried = await log.GetStatusAsync(cancellationToken);
        await cache.SetEntryAsync(Guid.NewGuid().ToString("N"), new CacheKey(CacheName, key), Entry(overwrites + 1), cancellationToken);
        var next = await log.GetStatusAsync(cancellationToken);

        _ = await Assert.That(read.Found).IsTrue();
        _ = await Assert.That(StoredValueProbe.Text(read.Value)).IsEqualTo($"value-{overwrites}");
        _ = await Assert.That(retention.SnapshotIndex > 0).IsTrue().Because("The restarted owner must recover from the compacted log.");
        _ = await Assert.That(retried.LastLogIndex).IsEqualTo(before.LastLogIndex).Because("A retry the snapshot covers must replay its outcome without appending.");
        _ = await Assert.That((next.LastLogIndex, next.CommitIndex)).IsEqualTo((before.LastLogIndex + 1, before.LastLogIndex + 1));
    }

    /// <summary>
    /// A follower stopped while the owner keeps writing is taken out of the quorum; once it is back it is caught up from the owner log
    /// and admitted again, and the compaction it blocked resumes, without a restart of the owner.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    public async Task StoppedFollowerRejoinsAndCompacts(CancellationToken cancellationToken)
    {
        const string scope = "group-log-follower-rejoin";
        await using var cluster = await StartClusterAsync("node-a", "node-b", "node-c", Options(scope, true, ManualMaintenanceInterval), cancellationToken);
        var owner = cluster[OwnerId];
        await ReplicaGroupFollowers.AwaitVerifiedAsync(owner, cancellationToken);
        await cluster.StopNodeAsync("node-c");
        _ = await OverwriteAsync(owner, [], Threshold * 3, cancellationToken);

        var restarted = await cluster.StartNodeAsync("node-c", Options(scope, false, ManualMaintenanceInterval), cancellationToken);
        await CompactAsync(owner, cancellationToken);

        await ReplicaGroupFollowers.AwaitCaughtUpAsync(owner, OwnerId, [("node-c", restarted)], cancellationToken);
        _ = await Assert.That((await OwnerLog(owner).GetRetentionAsync(cancellationToken)).SnapshotIndex > 0).IsTrue();
    }

    /// <summary>Verifies the restarted owner's replica slots, as its readiness service does, until every slot counts again.</summary>
    /// <param name="cluster">The running cluster.</param>
    /// <param name="owner">The restarted group owner.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    /// <returns>An asynchronous operation.</returns>
    /// <exception cref="TimeoutException">The owner did not verify every slot within the bound.</exception>
    private static async Task VerifyAsync(TestCluster<IntegrationStartOptions> cluster, ITestNodeHost owner, CancellationToken cancellationToken)
    {
        var committer = ReplicaNodeCommitters.OwnCommitter(owner);
        try
        {
            await committer.WaitUntilValueAsync(
                static async (replicaCommitter, token) => await replicaCommitter.VerifyReplicasAsync(token) == ReplicaVerification.AllReady,
                Bound,
                cancellationToken);
        }
        catch (TimeoutException exception)
        {
            throw new TimeoutException($"The restarted owner did not verify every replica slot; {await DescribeLogsAsync(cluster, cancellationToken)}.", exception);
        }
    }
}
