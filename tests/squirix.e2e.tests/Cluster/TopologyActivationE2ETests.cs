using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Hosting;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Networking;
using Squirix.Testing;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.E2ETests.Cluster;

/// <summary>Activated topology changes against an existing data directory are rejected at startup.</summary>
public sealed class TopologyActivationE2ETests
{
    /// <summary>Changing peers cannot allow a marked volume to rejoin a live cluster.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task LiveClusterRejectsLegacyVolume(CancellationToken cancellationToken)
    {
        using var heldA = ListenPortPool.EndToEndTests.HoldPort();
        using var heldB = ListenPortPool.EndToEndTests.HoldPort();
        using var heldC = ListenPortPool.EndToEndTests.HoldPort();
        using var dir = new TempDirectory("squirix-e2e-topology-live");
        ClusterNode[] clusterTopology = [new("nodeA", heldA.HttpUri), new("nodeB", heldB.HttpUri)];
        var optionsA = new ClusterStartOptions { ReplicaCount = 2, DataDir = PathKit.Combine(dir, "nodeA") };
        var optionsB = new ClusterStartOptions { ReplicaCount = 2, DataDir = PathKit.Combine(dir, "nodeB") };
        await using var cluster = TestCluster<ClusterStartOptions>.Create(clusterTopology);
        _ = await cluster.StartNodeAsync("nodeA", optionsA, cancellationToken);
        _ = await cluster.StartNodeAsync("nodeB", optionsB, cancellationToken);
        await cluster.StopNodeAsync("nodeA");
        await File.WriteAllBytesAsync(Path.Join(dir, "nodeA", "topology.stamp"), [], cancellationToken);

        // NodeB stays live while nodeA restarts with a peer set that differs from the activated one.
        ClusterNode[] changedTopology = [new("nodeA", heldA.HttpUri), new("nodeC", heldC.HttpUri)];
        var exception = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException, ITestNodeHost>(
            cluster.StartNodeAsync(new ClusterNode("nodeA", heldA.HttpUri), changedTopology, optionsA, cancellationToken),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);

        _ = await Assert.That(exception.Message).IsEqualTo("Legacy topology stamp found. Use a fresh volume.");
    }

    /// <summary>A stopped cluster cannot reuse a marked volume with a new generation.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task StoppedClusterRejectsLegacyVolume(CancellationToken cancellationToken)
    {
        using var heldA = ListenPortPool.EndToEndTests.HoldPort();
        using var heldB = ListenPortPool.EndToEndTests.HoldPort();
        using var dir = new TempDirectory("squirix-e2e-topology-stopped");
        ClusterNode[] clusterTopology = [new("nodeA", heldA.HttpUri), new("nodeB", heldB.HttpUri)];
        var dirA = PathKit.Combine(dir, "nodeA");
        var dirB = PathKit.Combine(dir, "nodeB");
        await using var cluster = TestCluster<ClusterStartOptions>.Create(clusterTopology);
        _ = await cluster.StartNodeAsync("nodeA", new ClusterStartOptions { ReplicaCount = 2, DataDir = dirA }, cancellationToken);
        _ = await cluster.StartNodeAsync("nodeB", new ClusterStartOptions { ReplicaCount = 2, DataDir = dirB }, cancellationToken);
        await cluster.StopNodeAsync("nodeA");
        await cluster.StopNodeAsync("nodeB");
        await File.WriteAllBytesAsync(Path.Join(dirA, "topology.stamp"), [1], cancellationToken);

        var exception = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException, ITestNodeHost>(
            cluster.StartNodeAsync("nodeA", new ClusterStartOptions { ReplicaCount = 2, DataDir = dirA, ConfigurationGeneration = 2 }, cancellationToken),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);

        _ = await Assert.That(exception.Message).IsEqualTo("Legacy topology stamp found. Use a fresh volume.");
    }
}
