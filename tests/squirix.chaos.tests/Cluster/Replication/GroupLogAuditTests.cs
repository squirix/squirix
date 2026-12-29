using System;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.Core;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Snapshot;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Hosting;
using Squirix.Testing.ServerHosting.Cluster.Replication;
using Squirix.Testing.ServerHosting.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.ChaosTests.Cluster.Replication;

/// <summary>Checks committed history after a leader stops.</summary>
public sealed class GroupLogAuditTests : GroupLogAuditFixture
{
    /// <summary>
    /// Writes before and after the leader stops, and a retry of an earlier write through the new leader, appear once each and identically on
    /// the two remaining members.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    public async Task AuditHoldsAcrossLeaderStop(CancellationToken cancellationToken)
    {
        await using var cluster = await StartClusterAsync(Three[0], Three[1], Three[2], Options("audit-failover"), cancellationToken);
        var probe = new ClusterLeaderProbe<IntegrationStartOptions>(cluster);
        var (former, formerTerm) = await probe.WaitForStableLeaderAsync(Group, Three, Bound, cancellationToken);
        var key = cluster[former].FindKeyOwnedBy(Scope, Group);
        var before = Guid.NewGuid().ToString("N");
        await CommitAsync(probe, cluster[former], key, before, cancellationToken);

        await cluster.StopNodeAsync(former);
        var survivors = Array.FindAll(Three, id => !string.Equals(id, former, StringComparison.Ordinal));
        _ = await probe.WaitForNewLeaderAsync(Group, formerTerm, Bound, cancellationToken);
        var (next, _) = await probe.WaitForStableLeaderAsync(Group, survivors, Bound, cancellationToken);
        await CommitAsync(probe, cluster[next], key, Guid.NewGuid().ToString("N"), cancellationToken);
        await CommitAsync(probe, cluster[next], key, before, cancellationToken);
        var report = await GroupLogAudit.RunAsync(cluster, Group, survivors, Bound, cancellationToken);

        _ = await Assert.That(report.ClientEntries).IsEqualTo(2);
    }

    /// <summary>Concurrent inserts evict once on all three copies. A promoted follower chooses subsequent victims and a restarted member catches up.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    public async Task EvictionSurvivesLeaderChange(CancellationToken cancellationToken)
    {
        var options = Options("capacity-failover", true);
        await using var cluster = await StartClusterAsync(Three[0], Three[1], Three[2], options, cancellationToken);
        var probe = new ClusterLeaderProbe<IntegrationStartOptions>(cluster);
        var (former, term) = await probe.WaitForStableLeaderAsync(Group, Three, Bound, cancellationToken);
        var keys = OwnedKeys(cluster[former]);
        var oldLeader = cluster[former];
        await oldLeader.GetRequiredService<SnapshotTriggerService>().StopAsync(cancellationToken);
        await Task.WhenAll(CommitAsync(probe, oldLeader, keys[0], "first", cancellationToken), CommitAsync(probe, oldLeader, keys[1], "second", cancellationToken));
        await CommitAsync(probe, oldLeader, keys[2], "third", cancellationToken);
        await VerifyCopiesAsync(cluster, Three, former, keys, keys[2], cancellationToken);
        var snapshot = oldLeader.GetRequiredService<Coordinator>();
        _ = await Assert.That(await snapshot.SnapshotAsync(oldLeader.GetRequiredService<IJournalCoordinator>(), cancellationToken)).IsTrue();

        await cluster.StopNodeAsync(former);
        var survivors = Array.FindAll(Three, id => !string.Equals(id, former, StringComparison.Ordinal));
        _ = await probe.WaitForNewLeaderAsync(Group, term, Bound, cancellationToken);
        var (next, _) = await probe.WaitForStableLeaderAsync(Group, survivors, Bound, cancellationToken);
        await CommitAsync(probe, cluster[next], keys[3], "fourth", cancellationToken);
        await CommitAsync(probe, cluster[next], keys[2], "third", cancellationToken);
        _ = await cluster.StartNodeAsync(former, Options("capacity-failover", true, false), cancellationToken);
        await VerifyCopiesAsync(cluster, Three, next, keys, keys[3], cancellationToken);
    }

    private static string[] OwnedKeys(ITestNodeHost host)
    {
        var owners = host.GetRequiredService<INodeLocator>();
        var keys = new string[4];
        var found = 0;
        var i = 0;
        while (found < keys.Length)
        {
            var key = i.ToString(CultureInfo.InvariantCulture);
            i++;
            if (string.Equals(owners.GetOwner(Scope, key), Group, StringComparison.Ordinal))
                keys[found++] = key;
        }

        return keys;
    }

    private static async Task VerifyCopiesAsync(TestCluster<IntegrationStartOptions> cluster, string[] nodes, string leader, string[] keys, string newest, CancellationToken token)
    {
        var index = cluster[leader].GetRequiredService<ReplicaGroupAppliers>().For(Group).AppliedIndex;
        var expected = cluster[leader].GetRequiredService<ICacheOwner<StoredValue>>().RawReader;
        foreach (var id in nodes)
        {
            var host = cluster[id];
            await host.GetRequiredService<ReplicaGroupAppliers>().For(Group).WaitAppliedAsync(index, token).WaitAsync(Bound, TimeProvider.System, token);
            var physical = host.GetRequiredService<ICacheOwner<StoredValue>>();
            _ = await Assert.That(host.GetRequiredService<ICacheStats>().EntryCount).IsEqualTo(2);
            _ = await Assert.That(physical.RawReader.GetEntryRaw(new CacheKey(Scope, newest), token)).IsNotNull();
            foreach (var key in keys)
            {
                var target = new CacheKey(Scope, key);
                _ = await Assert.That(StoredValueProbe.Text(physical.RawReader.GetEntryRaw(target, token)?.Value))
                                .IsEqualTo(StoredValueProbe.Text(expected.GetEntryRaw(target, token)?.Value));
            }
        }
    }
}
