using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Core;
using Squirix.Server.Node.Services;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Hosting;
using Squirix.Server.TestKit.Networking;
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

    /// <summary>The only node on the system wall clock; the others run an hour behind.</summary>
    private const string SystemClockNode = "nodeA";

    private static readonly SkewedTimeProvider Behind = new(TimeSpan.FromHours(-1));

    private static readonly TimeSpan Lifetime = TimeSpan.FromSeconds(2);

    /// <summary>A skewed minority cannot overwrite or resurrect an acknowledged, retried entry.</summary>
    /// <param name="replicas">The voting group size.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(3)]
    [Arguments(5)]
    [Timeout(120_000)]
    public async Task MinorityRetryPreservesExpiry(int replicas, CancellationToken token)
    {
        const string slow = "nodeA";
        var name = $"minority-retry-{replicas}";
        await using var fabric = new PartitionFabric();
        var options = FailoverSteps.Options(
            name,
            static node => string.Equals(node, slow, StringComparison.Ordinal) ? Behind : null,
            fabric,
            replicaCount: replicas,
            timing: FailoverTiming.ForRefusal(name));
        await using var cluster = replicas == 3
            ? await HostedCluster.StartThreeNodeAsync(name, options, true, token)
            : await HostedCluster.StartFiveNodeAsync(name, options, true, token);
        var nodes = replicas == 3 ? FailoverSteps.ThreeNodes : FailoverSteps.FiveNodes;
        var probe = new ClusterLeaderProbe<ClusterStartOptions>(cluster.Cluster);
        var (group, term) = await FindGroupLedByAsync(probe, nodes, slow, token);
        var peers = FailoverSteps.Except(nodes, slow);
        var majority = replicas == 3 ? peers : FailoverSteps.Except(peers, peers[0]);
        var owners = replicas == 3 ? KeyOwnerHelper.ThreeNode : KeyOwnerHelper.FiveNode;
        var key = owners.FindKeyOwnedBy(CacheName, group, "retry");
        var cacheKey = new CacheKey(CacheName, key);
        var bound = TimeSpan.FromSeconds(10);
        await using var former = WireClient.Connect(cluster.GetUri(slow));
        var deadline = DateTime.UtcNow.AddSeconds(15).AddTicks(1);
        var write = WireMutation.Set(CacheName, key, "original", deadline);
        var outcome = await former.SendAsync(write, bound, token);
        _ = await Assert.That(outcome).IsEqualTo(new WireOutcome(true, null));
        var original = await ReadCommittedAsync(cluster, slow, cacheKey, deadline, token);

        await PartitionAsync(fabric, slow, replicas == 5 ? peers[0] : null, majority);
        var (leader, nextTerm) = await probe.WaitForStableLeaderAsync(group, majority, FailoverSteps.Bound, token);
        _ = await Assert.That(nextTerm).IsGreaterThan(term);
        await using var elected = WireClient.Connect(cluster.GetUri(leader));
        _ = await Assert.That(await elected.SendAsync(write, bound, token)).IsEqualTo(outcome);
        _ = await Assert.That(await ReadCommittedAsync(cluster, leader, cacheKey, deadline, token)).IsEqualTo(original);
        var cache = await cluster.GetCacheAsync<string>(CacheName, leader, token);
        _ = await Assert.That((await cache.GetValueAsync(key, token)).Value).IsEqualTo("original");
        var conflict = WireMutation.Set(CacheName, key, "conflict");
        var refused = await NodeAsyncAssert.ThrowsAsync<WireCallException>(former.SendAsync(conflict, bound, token), FailoverSteps.Bound, TimeProvider.System, token);
        _ = await Assert.That(refused.StatusCode).IsEqualTo(WireStatus.Unavailable);

        await probe.Ledger(group).UntilValueAsync(
            (Cache: cache, Key: key),
            static async (s, ct) => !(await s.Cache.GetValueAsync(s.Key, ct)).Found,
            "majority commits expiry",
            token);
        _ = await Assert.That(DateTime.UtcNow).IsGreaterThanOrEqualTo(deadline);
        _ = await Assert.That(cluster.Cluster[slow].GetRequiredService<TimeProvider>().GetUtcNow().UtcDateTime).IsLessThan(deadline);
        var stale = await NodeAsyncAssert.ThrowsAsync<WireCallException>(former.ReadAsync(CacheName, key, bound, token), FailoverSteps.Bound, TimeProvider.System, token);
        _ = await Assert.That(stale.StatusCode).IsEqualTo(WireStatus.Unavailable);
        fabric.HealAll();
        _ = await probe.WaitForStableLeaderAsync(group, nodes, FailoverSteps.Bound, token);
        _ = await Assert.That(await former.ReadAsync(CacheName, key, bound, token)).IsFalse();
        _ = await Assert.That((await cache.GetValueAsync(key, token)).Found).IsFalse();
    }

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
        var status = await log!.GetStatusAsync(token);
        var committed = status.CommitIndex;
        var page = await log.ReadEntriesAsync(committed, 1, token);
        var record = await Assert.That(ReplicaLogCodec.DecodeBorrowed(page.Entries[0].Payload)).IsNotNull();
        var deadline = record.DecidedUtcTicks + ttl.Ticks;
        _ = await Assert.That(record.ExpiresUtcTicks).IsEqualTo(deadline);
        _ = await Assert.That(entry.ExpiresUtc?.Ticks).IsEqualTo(deadline);

        var applied = cluster.Cluster[leader].GetRequiredService<ReplicaGroupCommitters>().For(group).Applier.AppliedIndex;
        _ = await Assert.That(applied).IsGreaterThanOrEqualTo(committed);
        TestContext.Current?.Output.WriteLine(
            $"group={group} leader={leader} term={term} decidedUtcTicks={record.DecidedUtcTicks} deadline={deadline} " +
            $"durable={status.LastLogIndex} committed={committed} checkpoint={status.LastAppliedIndex} applied={applied}");
        await cluster.StopNodeAsync(leader);
        _ = await probe.WaitForNewLeaderAsync(group, term, FailoverSteps.Bound, token);
        var survivors = FailoverSteps.Except(nodes, leader);
        var (next, nextTerm) = await probe.WaitForStableLeaderAsync(group, survivors, FailoverSteps.Bound, token);
        var recovered = cluster.Cluster[next].GetRequiredService<ReplicaGroupCommitters>().For(group).Applier.AppliedIndex;
        _ = await Assert.That(recovered).IsGreaterThanOrEqualTo(committed);
        TestContext.Current?.Output.WriteLine($"successor={next} term={nextTerm} applied={recovered}");
        var replacement = cluster.Cluster[next].GetRequiredService<ICacheOwner<StoredValue>>();
        _ = await Assert.That(replacement.GetValueWithDeadline(cacheKey, token).ExpiresUtc?.Ticks).IsEqualTo(deadline);
    }

    /// <summary>
    /// A group led by the system-clock node writes an entry with a two-second lifetime; once a read through the SDK finds it expired, the
    /// leader stops, and reads through two survivors with clocks an hour behind, still find it absent. By the clock of the new
    /// leader the entry has not yet expired when it is read.
    /// </summary>
    /// <param name="replicas">The number of voting nodes.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments(3)]
    [Arguments(5)]
    [Timeout(120_000)]
    [ExecutionPriority(Priority.Critical)]
    public async Task ExpiredEntryDoesNotReappearAfterFailover(int replicas, CancellationToken cancellationToken)
    {
        var testName = replicas == 3 ? nameof(ExpiredEntryDoesNotReappearAfterFailover) : "expiry-skew-five";
        var options = FailoverSteps.Options(testName, static nodeId => string.Equals(nodeId, SystemClockNode, StringComparison.Ordinal) ? null : Behind, replicaCount: replicas);
        var nodes = replicas == 3 ? FailoverSteps.ThreeNodes : FailoverSteps.FiveNodes;
        await using var cluster = replicas == 3
            ? await HostedCluster.StartThreeNodeAsync(testName, options, true, cancellationToken)
            : await HostedCluster.StartFiveNodeAsync(testName, options, true, cancellationToken);
        var probe = new ClusterLeaderProbe<ClusterStartOptions>(cluster.Cluster);
        var (group, formerTerm) = await FindGroupLedByAsync(probe, nodes, SystemClockNode, cancellationToken);
        var survivors = FailoverSteps.Except(nodes, SystemClockNode);
        var first = await (await cluster.ConnectClientAsync(survivors[0], cancellationToken)).GetCacheAsync<string>(CacheName, cancellationToken);
        var second = await (await cluster.ConnectClientAsync(survivors[1], cancellationToken)).GetCacheAsync<string>(CacheName, cancellationToken);
        var owners = replicas == 3 ? KeyOwnerHelper.ThreeNode : KeyOwnerHelper.FiveNode;
        var key = owners.FindKeyOwnedBy(CacheName, group, "expiry");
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

    private static async Task<long> ReadCommittedAsync(HostedCluster cluster, string node, CacheKey key, DateTime deadline, CancellationToken token)
    {
        var owner = cluster.Cluster[node].GetRequiredService<ICacheOwner<StoredValue>>();
        var entry = await Assert.That(owner.RawReader.GetEntryRaw(key, token)).IsNotNull();
        _ = await Assert.That(entry.ExpiresUtc).IsEqualTo(deadline);
        return entry.Version;
    }

    private static Task PartitionAsync(PartitionFabric fabric, string leader, string? follower, string[] majority)
    {
        var cuts = new List<Task>();
        foreach (var node in majority)
        {
            cuts.Add(fabric.PartitionAsync(leader, node));
            if (follower != null)
                cuts.Add(fabric.PartitionAsync(follower, node));
        }

        return Task.WhenAll(cuts);
    }

    /// <summary>Finds a group a given node leads stably among all voting nodes.</summary>
    /// <param name="probe">The leader probe.</param>
    /// <param name="nodes">The voting nodes.</param>
    /// <param name="nodeId">The node that must lead.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    /// <returns>The group, named after its owner, and the term the node leads it in.</returns>
    /// <exception cref="InvalidOperationException">The node leads no group.</exception>
    private static async Task<(string Group, ulong Term)> FindGroupLedByAsync(ClusterLeaderProbe<ClusterStartOptions> probe, string[] nodes, string nodeId, CancellationToken cancellationToken)
    {
        foreach (var group in nodes)
        {
            var (leader, term) = await probe.WaitForStableLeaderAsync(group, nodes, FailoverSteps.Bound, cancellationToken);
            if (string.Equals(leader, nodeId, StringComparison.Ordinal))
                return (group, term);
        }

        throw new InvalidOperationException($"Node {nodeId} leads no group, so no group fails over away from it.");
    }
}
