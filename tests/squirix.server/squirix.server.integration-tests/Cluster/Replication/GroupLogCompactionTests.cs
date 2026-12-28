using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Core;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Hosting;
using Squirix.Server.TestKit.Replication;
using Squirix.Testing.ServerHosting.Cluster.Replication;
using Squirix.Testing.ServerHosting.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>Checks log bounds and repeated compaction under steady writes.</summary>
public sealed class GroupLogCompactionTests : GroupLogCompactionFixture
{
    /// <summary>The group log maintenance interval of the test nodes that rely on the timer, far below the production default so the bound above holds.</summary>
    private static readonly TimeSpan MaintenanceInterval = TimeSpan.FromMilliseconds(100);

    /// <summary>The poll interval used while waiting for the owner maintenance service.</summary>
    private static readonly TimeSpan MaintenancePollInterval = TimeSpan.FromMilliseconds(50);

    /// <summary>After many overwrites the owner's group log holds a published snapshot and a bounded number of entries, compacted by the production maintenance timer.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task GroupLogStaysBoundedUnderOverwrites(CancellationToken cancellationToken)
    {
        await using var cluster = await StartClusterAsync("node-a", "node-b", "node-c", Options("group-log-bounded", true, MaintenanceInterval), cancellationToken);
        var owner = cluster[OwnerId];
        await ReplicaGroupFollowers.AwaitVerifiedAsync(owner, cancellationToken);
        _ = await OverwriteAsync(owner, Followers(cluster), 200, cancellationToken);

        var log = OwnerLog(owner);
        await AwaitCompactedAsync(log, Threshold * 2, cancellationToken);
        var status = await log.GetStatusAsync(cancellationToken);

        // Maintenance may still compact the log, so read the readiness report between matching retention samples.
        var (retention, reported) = await ReadStableStateAsync(owner, log, cancellationToken);

        var logs = await DescribeLogsAsync(cluster, cancellationToken);
        _ = await Assert.That(GroupSnapshotFile.Exists(owner.DataDir, OwnerId)).IsTrue().Because($"Compaction must publish the group snapshot; {logs}.");
        _ = await Assert.That(retention.RetainedEntries <= Threshold * 2).IsTrue().Because("The group log must keep at most twice the threshold.");
        _ = await Assert.That(status.LastLogIndex >= 200).IsTrue().Because("Every overwrite must stay counted in the log index.");

        _ = await Assert.That(reported.GetProperty("snapshotIndex").GetUInt64()).IsEqualTo(retention.SnapshotIndex);
        _ = await Assert.That(reported.GetProperty("retainedEntries").GetInt32()).IsEqualTo(retention.RetainedEntries);
        _ = await Assert.That(reported.GetProperty("logBytes").GetInt64()).IsEqualTo(retention.LogBytes);
        var metrics = await HttpClient.GetStringAsync(new Uri(owner.ManagementUri, "/metrics"), cancellationToken);
        _ = await Assert.That(metrics).Contains("squirix_replication_log_compactions_total{", StringComparison.Ordinal);
    }

    /// <summary>
    /// Under a steady write load the owner compacts repeatedly while writes are in flight, so the gated step fires between commits, and once the
    /// writes stop the log compacts down to the threshold.
    /// </summary>
    /// <remarks>
    /// Runs apart from the other tests: its writes go one after another and each waits for several durable file operations, so beside tests
    /// that write to the same disk its pace would measure the load of the machine, not the product.
    /// <para>
    /// The log size during the load is not bounded by the product: a step refuses while a ready follower has not acknowledged the last commit,
    /// so how many entries pile up between two steps follows the follower's delay on the host, not the compaction.
    /// </para>
    /// </remarks>
    /// <param name="cancellationToken">The test cancellation token.</param>
    /// <exception cref="TimeoutException">The writes or the compactions did not reach their counts within twice the bound.</exception>
    [Test]
    [NotInParallel]
    public async Task SteadyLoadCompactsRepeatedly(CancellationToken cancellationToken)
    {
        const int writes = 300;
        const int requiredCompactions = 2;
        await using var cluster = await StartClusterAsync("node-a", "node-b", "node-c", Options("group-log-steady", true, ManualMaintenanceInterval), cancellationToken);
        var owner = cluster[OwnerId];
        await ReplicaGroupFollowers.AwaitVerifiedAsync(owner, cancellationToken);
        var log = OwnerLog(owner);
        var key = owner.FindKeyOwnedBy(CacheName, OwnerId);
        var cache = owner.GetCache<StoredValue>(CacheName);
        var compactions = new StrongBox<int>();
        var snapshotIndexes = new List<ulong>();
        using var writerDone = new CancellationTokenSource();

        // The maintenance step runs concurrently with the writer; a step the followers or the gate refuse is simply tried again.
        var compactor = CompactWhileAsync(owner, (compactions, snapshotIndexes), writerDone.Token, cancellationToken);

        try
        {
            var started = Stopwatch.GetTimestamp();
            var i = 0;
            while (true)
            {
                i++;
                await cache.SetEntryAsync(Guid.NewGuid().ToString("N"), new CacheKey(CacheName, key), new NodeCacheEntry<StoredValue> { Value = StoredValue.FromText($"value-{i}"), Version = i }, cancellationToken);
                if (i >= writes && Volatile.Read(ref compactions.Value) >= requiredCompactions)
                    break;

                if (Stopwatch.GetElapsedTime(started) < Bound * 2)
                    continue;
                var fired = Volatile.Read(ref compactions.Value);
                var state = await DescribeLogsAsync(cluster, cancellationToken);
                throw new TimeoutException($"The steady load made {i} of {writes} writes and {fired} of {requiredCompactions} compactions within twice the bound; {state}.");
            }
        }
        finally
        {
            await writerDone.CancelAsync();
            await compactor;
        }

        var logs = await DescribeLogsAsync(cluster, cancellationToken);
        _ = await Assert.That(Volatile.Read(ref compactions.Value) >= requiredCompactions).IsTrue().Because($"Compaction must fire repeatedly while writes go on; compactions: {compactions.Value}; {logs}.");
        var stalled = -1;
        for (var c = 1; c < snapshotIndexes.Count && stalled < 0; c++)
        {
            if (snapshotIndexes[c] <= snapshotIndexes[c - 1])
                stalled = c;
        }

        _ = await Assert.That(stalled).IsEqualTo(-1).Because("Each compaction under load must cover new writes: its snapshot index must pass the previous one.");

        if ((await log.GetRetentionAsync(cancellationToken)).RetainedEntries > Threshold * 2)
            await CompactAsync(owner, cancellationToken);

        var settled = await log.GetRetentionAsync(cancellationToken);
        _ = await Assert.That(settled.RetainedEntries <= Threshold * 2).IsTrue().Because($"Once the writes stop the log must compact to the threshold; retained entries: {settled.RetainedEntries}.");
    }

    /// <summary>Polls the owner's log until a snapshot is published and at most <paramref name="retained" /> entries remain.</summary>
    /// <param name="log">The owner's group log.</param>
    /// <param name="retained">The most entries the log may keep.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    /// <returns>An asynchronous operation.</returns>
    /// <exception cref="TimeoutException">The maintenance timer did not compact the log within the bound.</exception>
    private static async Task AwaitCompactedAsync(IFollowerLog log, int retained, CancellationToken cancellationToken)
    {
        var retention = default(FollowerLogRetention);
        try
        {
            await log.WaitUntilValueAsync(
                async (current, token) =>
                {
                    retention = await current.GetRetentionAsync(token);
                    return retention.SnapshotIndex > 0 && retention.RetainedEntries <= retained;
                },
                Bound,
                cancellationToken);
        }
        catch (TimeoutException exception)
        {
            throw new TimeoutException($"The owner group log was not compacted within {Bound}; last retention {retention}.", exception);
        }
    }

    /// <summary>Runs the maintenance step of the owner repeatedly until told to stop, counting the passes that compacted.</summary>
    /// <param name="owner">The group owner.</param>
    /// <param name="compactions">The counter of passes that compacted the log, and the snapshot index each of them left.</param>
    /// <param name="stop">Signals that the loop ends after its current pass.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    /// <returns>An asynchronous operation.</returns>
    private static async Task CompactWhileAsync(
        ITestNodeHost owner,
        (StrongBox<int> Count, List<ulong> SnapshotIndexes) compactions,
        CancellationToken stop,
        CancellationToken cancellationToken)
    {
        var log = OwnerLog(owner);
        while (!stop.IsCancellationRequested)
        {
            var outcome = await CompactOnceAsync(owner, cancellationToken);
            if (outcome == ReplicaLogCompactionOutcome.Compacted)
            {
                compactions.SnapshotIndexes.Add((await log.GetRetentionAsync(cancellationToken)).SnapshotIndex);
                _ = Interlocked.Increment(ref compactions.Count.Value);
            }
            else
            {
                await Task.Delay(TimeSpan.FromMilliseconds(10), TimeProvider.System, cancellationToken);
            }
        }
    }

    /// <summary>Reads the owner log retention, its file size, and the readiness report of the owned group as one state.</summary>
    /// <param name="owner">The group owner.</param>
    /// <param name="log">The owner's group log.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    /// <returns>The retention and the reported group, read while the retention did not change.</returns>
    /// <exception cref="TimeoutException">The log kept changing for the whole bound.</exception>
    private async Task<(FollowerLogRetention Retention, JsonElement Reported)> ReadStableStateAsync(ITestNodeHost owner, IFollowerLog log, CancellationToken cancellationToken)
    {
        var started = Stopwatch.GetTimestamp();
        while (true)
        {
            var before = await log.GetRetentionAsync(cancellationToken);
            var reported = await ReadyDetailsGroupAsync(owner, cancellationToken);
            var after = await log.GetRetentionAsync(cancellationToken);
            if (before == after)
                return (after, reported);

            if (Stopwatch.GetElapsedTime(started) >= Bound)
                throw new TimeoutException($"The owner group log kept changing; last retention {after}.");

            await Task.Delay(MaintenancePollInterval, TimeProvider.System, cancellationToken);
        }
    }

    /// <summary>Reads the owned group's entry of <c language="csharp">/health/ready/details</c>.</summary>
    /// <param name="owner">The group owner.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    /// <returns>The <c language="csharp">replicaGroups</c> element of the owned group.</returns>
    /// <exception cref="InvalidOperationException">The details report no entry for the owned group.</exception>
    private async Task<JsonElement> ReadyDetailsGroupAsync(ITestNodeHost owner, CancellationToken cancellationToken)
    {
        var text = await HttpClient.GetStringAsync(new Uri(owner.ManagementUri, "/health/ready/details"), cancellationToken);
        using var document = JsonDocument.Parse(text);
        foreach (var group in document.RootElement.GetProperty("replicaGroups").EnumerateArray())
        {
            if (string.Equals(group.GetProperty("groupId").GetString(), OwnerId, StringComparison.Ordinal))
                return group.Clone();
        }

        throw new InvalidOperationException("The readiness details report no entry for the owned group.");
    }
}
