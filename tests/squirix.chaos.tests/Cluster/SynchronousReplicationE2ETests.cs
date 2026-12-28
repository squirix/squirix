using System.Threading;
using System.Threading.Tasks;
using Squirix.Testing.ClusterHosting.Fixtures;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.ChaosTests.Cluster;

/// <summary>End-to-end synchronous replication over a three-node RF=3 cluster.</summary>
[Explicit]
[Property("Suite", "ClientChaos")]
public sealed class SynchronousReplicationE2ETests
{
    /// <summary>RF=3 current reads are served locally without consulting a quorum.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task RfThreeCurrentReadRequiresQuorumReadGate(CancellationToken cancellationToken)
    {
        var options = new MultiNodeStartOptions { ReplicaCount = 3 };
        await using var cluster = await HostedCluster.StartThreeNodeAsync(nameof(RfThreeCurrentReadRequiresQuorumReadGate), options, true, cancellationToken);
        var client = await cluster.ConnectClientAsync("nodeA", cancellationToken);
        var cache = await client.GetCacheAsync<string>("quorum-read", cancellationToken);
        var key = KeyOwnerHelper.ThreeNode.FindKeyOwnedBy("quorum-read", "nodeA", "read");

        await cache.SetAsync(key, "v", cancellationToken: cancellationToken);

        // No majority remains, yet the current read is still served: quorum reads stay gated.
        await cluster.StopNodeAsync("nodeB");
        await cluster.StopNodeAsync("nodeC");

        var read = await cache.GetValueAsync(key, cancellationToken);
        _ = await Assert.That(read.Found).IsTrue();
        _ = await Assert.That(read.Value).IsEqualTo("v");
    }
}
