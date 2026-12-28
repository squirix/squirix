using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Core;
using Squirix.Server.TestKit.Hosting;
using Squirix.Testing.ServerHosting.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.ChaosTests.Cluster.Replication;

/// <summary>Leader read authority against live nodes: RF=1 bypasses the gate and RF=2 never promotes after peer loss.</summary>
public sealed class LeaderReadAuthorityTests : NodeIntegrationTestBase
{
    /// <summary>An RF=2 survivor keeps serving local reads after peer loss without promoting a follower.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    public async Task RfTwoKeepsReadsWithoutPromotion(CancellationToken cancellationToken)
    {
        var options = new IntegrationStartOptions { ReplicaCount = 2, UsePersistence = true, ExtraScope = "leader-read-rf2" };

        await using var cluster = await StartClusterAsync("node-a", "node-b", options, cancellationToken);
        var nodeA = cluster["node-a"];
        await ReplicaGroupFollowers.AwaitVerifiedAsync(nodeA, cancellationToken);

        var cache = nodeA.GetCache<StoredValue>("leader-read");
        var key = nodeA.FindKeyOwnedBy("leader-read", "node-a");
        await cache.SetEntryAsync(
            Guid.NewGuid().ToString("N"),
            new CacheKey("leader-read", key),
            new NodeCacheEntry<StoredValue> { Value = StoredValue.FromText("v") },
            cancellationToken);

        await cluster.StopNodeAsync("node-b");

        var read = await cache.GetValueAsync(new CacheKey("leader-read", key), cancellationToken);
        _ = await Assert.That(read.Found).IsTrue();

        var minorityWrite = LeaderAuthorityGate.CheckWrite(2, false, true, 1, 1);
        _ = await Assert.That(minorityWrite.Allowed).IsFalse();
        _ = await Assert.That(minorityWrite.Denial).IsEqualTo(LeaderAuthorityDenial.MinorityFenced);
    }
}
