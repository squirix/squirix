using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Core;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Hosting;
using Squirix.Server.TestKit.Networking;
using Squirix.Testing.ServerHosting.Support;

namespace Squirix.Testing.ServerHosting.Cluster.Replication;

/// <summary>
/// An RF=3 group owner compacts its group log once it reaches the entry threshold, and recovers from the compacted log. One test lets the
/// production maintenance timer compact; the others run the same maintenance step by hand, so no pass races the writes.
/// </summary>
public abstract class GroupLogCompactionFixture : NodeIntegrationTestBase
{
    private protected const string CacheName = "group-log-compaction";

    private protected const string OwnerId = "node-a";

    private protected const int Threshold = 16;

    /// <summary>Bounds every wait; a healthy owner compacts within a few passes, so the bound only absorbs a loaded machine.</summary>
    private protected static readonly TimeSpan Bound = TimeSpan.FromSeconds(30);

    /// <summary>The maintenance interval of the test nodes that compact by hand; no timer pass fires within a test.</summary>
    private protected static readonly TimeSpan ManualMaintenanceInterval = TimeSpan.FromDays(1);

    /// <summary>Runs the maintenance step of the owner by hand until it compacts the log.</summary>
    /// <param name="owner">The group owner, whose followers already hold its log.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    /// <returns>An asynchronous operation.</returns>
    /// <exception cref="TimeoutException">The step did not compact the log within the bound.</exception>
    private protected static async Task CompactAsync(ITestNodeHost owner, CancellationToken cancellationToken)
    {
        var outcome = ReplicaLogCompactionOutcome.FollowerBehind;
        try
        {
            await owner.WaitUntilValueAsync(
                async (host, token) =>
                {
                    outcome = await CompactOnceAsync(host, token);
                    return outcome == ReplicaLogCompactionOutcome.Compacted;
                },
                Bound,
                cancellationToken);
        }
        catch (TimeoutException exception)
        {
            throw new TimeoutException($"The compaction step did not compact the owner group log within {Bound}; last outcome {outcome}.", exception);
        }
    }

    /// <summary>Runs the maintenance step of the owner once by hand: flushes the applied index, then compacts through the commit index.</summary>
    /// <param name="owner">The group owner.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    /// <returns>The outcome of the compaction step.</returns>
    private protected static async Task<ReplicaLogCompactionOutcome> CompactOnceAsync(ITestNodeHost owner, CancellationToken cancellationToken)
    {
        var committer = ReplicaNodeCommitters.OwnCommitter(owner);
        var journal = owner.GetRequiredService<IJournalCoordinator>();
        var policy = ReplicaLogCompactionPolicy.From(owner.GetRequiredService<PersistenceOptions>());
        await committer.FlushAppliedAsync(journal, cancellationToken);
        return await committer.CompactOwnedLogAsync(policy, journal, cancellationToken);
    }

    /// <summary>Describes the last log index each node holds of the owned group log, for failure messages.</summary>
    /// <param name="cluster">The running cluster.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    /// <returns>The owner's and each follower's last log index of the owned group.</returns>
    private protected static async Task<string> DescribeLogsAsync(TestCluster<IntegrationStartOptions> cluster, CancellationToken cancellationToken)
    {
        var owner = await OwnerLog(cluster[OwnerId]).GetStatusAsync(cancellationToken);
        _ = cluster["node-b"].GetRequiredService<ReplicaGroupRegistry>().TryGetLog(OwnerId, out var first);
        _ = cluster["node-c"].GetRequiredService<ReplicaGroupRegistry>().TryGetLog(OwnerId, out var second);
        var b = await first!.GetStatusAsync(cancellationToken);
        var c = await second!.GetStatusAsync(cancellationToken);
        return $"owner last {owner.LastLogIndex} commit {owner.CommitIndex}, node-b last {b.LastLogIndex}, node-c last {c.LastLogIndex}";
    }

    private protected static NodeCacheEntry<StoredValue> Entry(int version) => new() { Value = StoredValue.FromText($"value-{version}"), Version = version };

    private protected static (string Id, ITestNodeHost Host)[] Followers(TestCluster<IntegrationStartOptions> cluster) => [("node-b", cluster["node-b"]), ("node-c", cluster["node-c"])];

    private protected static IntegrationStartOptions Options(string scope, bool clean, TimeSpan maintenanceInterval, PartitionFabric? fabric = null) => new()
    {
        ReplicaCount = 3,
        UsePersistence = true,
        CleanTestDir = clean,
        ExtraScope = scope,
        PartitionFabric = fabric,
        PersistenceOptions = new PersistenceOptions { JournalMaxSegmentMb = 64, ReplicaLogCompactionEntries = Threshold },
        MetricsEnabled = true,
        PrometheusMetricsEnabled = true,
        ServicesConfigure = services => SetMaintenanceInterval(services, maintenanceInterval),
    };

    /// <summary>Overwrites one key owned by node-a, each write with a fresh operation identifier, and waits after the last write until the followers hold it.</summary>
    /// <param name="owner">The group owner.</param>
    /// <param name="followers">The followers that must hold every write before the method returns; none when they need not keep up.</param>
    /// <param name="count">The number of overwrites.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    /// <returns>The operation identifiers, in write order; write number i stores value-i at version i.</returns>
    private protected static async Task<string[]> OverwriteAsync(ITestNodeHost owner, (string Id, ITestNodeHost Host)[] followers, int count, CancellationToken cancellationToken)
    {
        var key = owner.FindKeyOwnedBy(CacheName, OwnerId);
        var cache = owner.GetCache<StoredValue>(CacheName);
        var operations = new string[count];
        for (var i = 1; i <= count; i++)
        {
            operations[i - 1] = Guid.NewGuid().ToString("N");
            await cache.SetEntryAsync(operations[i - 1], new CacheKey(CacheName, key), Entry(i), cancellationToken);
        }

        await ReplicaGroupFollowers.AwaitCaughtUpAsync(owner, OwnerId, followers, cancellationToken);
        return operations;
    }

    private protected static IFollowerLog OwnerLog(ITestNodeHost owner)
    {
        _ = owner.GetRequiredService<ReplicaGroupRegistry>().TryGetLog(OwnerId, out var log);
        return log!;
    }

    /// <summary>Replaces the group log maintenance schedule.</summary>
    /// <param name="services">The node service collection.</param>
    /// <param name="interval">The delay between two maintenance passes.</param>
    private protected static void SetMaintenanceInterval(TestServiceCollection services, TimeSpan interval)
    {
        for (var i = services.Count - 1; i >= 0; i--)
        {
            if (services[i].ServiceType == typeof(ReplicaLogCompactionOptions))
                services.RemoveAt(i);
        }

        _ = services.AddSingleton(new ReplicaLogCompactionOptions { Interval = interval });
    }
}
