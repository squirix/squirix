using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Core;
using Squirix.Server.TestKit.Hosting;
using Squirix.Testing.ClusterHosting.Fixtures;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using TUnit.Core.Enums;

namespace Squirix.ChaosTests.Cache.MultiNode.Failover;

/// <summary>
/// An entry a client saw expire stays expired after its group fails over to a leader whose wall clock runs behind: the new leader does not
/// bring it back, though by its own clock the entry is still live.
/// </summary>
[Explicit]
[Property("Suite", "ClientChaos")]
public sealed class ExpiryFailoverTests
{
    private const string CacheName = "expiry-failover";

    /// <summary>The only node on the system wall clock; the other two run an hour behind.</summary>
    private const string SystemClockNode = "nodeA";

    private static readonly SkewedTimeProvider Behind = new(TimeSpan.FromHours(-1));

    private static readonly TimeSpan Lifetime = TimeSpan.FromSeconds(2);

    /// <summary>A newly elected leader retains the exact SDK deadline committed by its predecessor.</summary>
    /// <param name="replicas">The number of voting nodes.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(3)]
    [Arguments(5)]
    [Timeout(120_000)]
    public async Task ElectionPreservesDeadline(int replicas, CancellationToken token)
    {
        const string group = "nodeA";
        var name = replicas == 3 ? "expiry-ticks-three" : "expiry-ticks-five";
        var options = FailoverSteps.Options(name, replicaCount: replicas);
        await using var cluster = replicas == 3
            ? await HostedCluster.StartThreeNodeAsync(name, options, true, token)
            : await HostedCluster.StartFiveNodeAsync(name, options, true, token);
        var nodes = replicas == 3 ? FailoverSteps.ThreeNodes : FailoverSteps.FiveNodes;
        var probe = new ClusterLeaderProbe<ClusterStartOptions>(cluster.Cluster);
        var (leader, term) = await probe.WaitForStableLeaderAsync(group, nodes, FailoverSteps.Bound, token);
        var owners = replicas == 3 ? KeyOwnerHelper.ThreeNode : KeyOwnerHelper.FiveNode;
        var key = owners.FindKeyOwnedBy(CacheName, group, "ticks");
        var cache = await (await cluster.ConnectClientAsync(leader, token)).GetCacheAsync<string>(CacheName, token);
        var ttl = TimeSpan.FromMinutes(5) + TimeSpan.FromTicks(1);
        await cache.SetAsync(key, "value", Expiry.In(ttl), token);
        var cacheKey = new CacheKey(CacheName, key);
        var original = cluster.Cluster[leader].GetRequiredService<ICacheOwner<StoredValue>>();
        var entry = await Assert.That(original.RawReader.GetEntryRaw(cacheKey, token)).IsNotNull();
        var registry = cluster.Cluster[leader].GetRequiredService<ReplicaGroupRegistry>();
        _ = await Assert.That(registry.TryGetLog(group, out var log)).IsTrue();
        var committed = (await log!.GetStatusAsync(token)).CommitIndex;
        var page = await log.ReadEntriesAsync(committed, 1, token);
        var record = await Assert.That(ReplicaLogCodec.DecodeBorrowed(page.Entries[0].Payload)).IsNotNull();
        var deadline = record.DecidedUtcTicks + ttl.Ticks;
        _ = await Assert.That(record.ExpiresUtcTicks).IsEqualTo(deadline);
        _ = await Assert.That(entry.ExpiresUtc?.Ticks).IsEqualTo(deadline);

        await cluster.StopNodeAsync(leader);
        _ = await probe.WaitForNewLeaderAsync(group, term, FailoverSteps.Bound, token);
        var survivors = FailoverSteps.Except(nodes, leader);
        var (next, _) = await probe.WaitForStableLeaderAsync(group, survivors, FailoverSteps.Bound, token);
        var replacement = cluster.Cluster[next].GetRequiredService<ICacheOwner<StoredValue>>();
        _ = await Assert.That(replacement.GetValueWithDeadline(cacheKey, token).ExpiresUtc?.Ticks).IsEqualTo(deadline);
    }

    /// <summary>
    /// A group led by the system-clock node writes an entry with a two-second lifetime; once a read through the SDK finds it expired, the
    /// leader stops, and reads through both survivors, one of which now leads an hour behind, still find it absent. By the clock of the new
    /// leader the entry has not yet expired when it is read.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Timeout(120_000)]
    [ExecutionPriority(Priority.Critical)]
    public async Task ExpiredEntryDoesNotReappearAfterFailover(CancellationToken cancellationToken)
    {
        const string testName = nameof(ExpiredEntryDoesNotReappearAfterFailover);
        var options = FailoverSteps.Options(testName, static nodeId => string.Equals(nodeId, SystemClockNode, StringComparison.Ordinal) ? null : Behind);
        await using var cluster = await HostedCluster.StartThreeNodeAsync(testName, options, true, cancellationToken);
        var probe = new ClusterLeaderProbe<ClusterStartOptions>(cluster.Cluster);
        var (group, formerTerm) = await FindGroupLedByAsync(probe, SystemClockNode, cancellationToken);
        var survivors = FailoverSteps.Except(FailoverSteps.ThreeNodes, SystemClockNode);
        var first = await (await cluster.ConnectClientAsync(survivors[0], cancellationToken)).GetCacheAsync<string>(CacheName, cancellationToken);
        var second = await (await cluster.ConnectClientAsync(survivors[1], cancellationToken)).GetCacheAsync<string>(CacheName, cancellationToken);
        var key = KeyOwnerHelper.ThreeNode.FindKeyOwnedBy(CacheName, group, "expiry");
        var written = TimeProvider.System.GetUtcNow();
        await first.SetAsync(key, "ephemeral", Expiry.In(Lifetime), cancellationToken);

        // Waits for real time to pass the deadline: the read on the leader decides the expiry and commits it.
        await probe.Ledger(group).UntilValueAsync(
            (Cache: first, Key: key),
            static async (s, token) => !(await s.Cache.GetValueAsync(s.Key, token)).Found,
            "a read finds the entry expired",
            cancellationToken);

        await cluster.StopNodeAsync(SystemClockNode);
        var (leader, term) = await probe.WaitForNewLeaderAsync(group, formerTerm, FailoverSteps.Bound, cancellationToken);
        _ = await probe.WaitForStableLeaderAsync(group, survivors, FailoverSteps.Bound, cancellationToken);
        var attempts = new List<EventualAttempt>();
        var throughFirst = await Eventually.SucceedsAsync(
            (Cache: first, Key: key),
            static (s, token) => s.Cache.GetValueAsync(s.Key, token),
            FailoverSteps.Bound,
            attempts,
            cancellationToken);
        var throughSecond = await Eventually.SucceedsAsync(
            (Cache: second, Key: key),
            static (s, token) => s.Cache.GetValueAsync(s.Key, token),
            FailoverSteps.Bound,
            attempts,
            cancellationToken);
        var leaderClock = cluster.Cluster[leader].GetRequiredService<TimeProvider>();
        var leaderNow = leaderClock.GetUtcNow();

        _ = await Assert.That(leaderClock).IsSameReferenceAs(Behind);
        _ = await Assert.That(written + Lifetime).IsGreaterThan(leaderNow).Because("By the clock of the new leader the entry must still be live, or the reads prove nothing.");
        _ = await Assert.That(term).IsGreaterThan(formerTerm);
        _ = await Assert.That(throughFirst.Found).IsFalse().Because(Eventually.Dump(attempts));
        _ = await Assert.That(throughSecond.Found).IsFalse().Because(Eventually.Dump(attempts));
    }

    /// <summary>Finds a group a given node leads stably; with three replicas every node is a member of every group.</summary>
    /// <param name="probe">The leader probe.</param>
    /// <param name="nodeId">The node that must lead.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    /// <returns>The group, named after its owner, and the term the node leads it in.</returns>
    /// <exception cref="InvalidOperationException">The node leads no group.</exception>
    private static async Task<(string Group, ulong Term)> FindGroupLedByAsync(ClusterLeaderProbe<ClusterStartOptions> probe, string nodeId, CancellationToken cancellationToken)
    {
        foreach (var group in FailoverSteps.ThreeNodes)
        {
            var (leader, term) = await probe.WaitForStableLeaderAsync(group, FailoverSteps.ThreeNodes, FailoverSteps.Bound, cancellationToken);
            if (string.Equals(leader, nodeId, StringComparison.Ordinal))
                return (group, term);
        }

        throw new InvalidOperationException($"Node {nodeId} leads no group, so no group fails over away from it.");
    }
}
