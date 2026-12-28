using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Hosting;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Networking;
using Squirix.Testing;
using Squirix.Testing.ClusterHosting.Fixtures;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.E2ETests;

/// <summary>Legacy data cannot be adopted by a replacement node.</summary>
public sealed class LegacyVolumeE2ETests
{
    /// <summary>A replacement with a different identity cannot reuse a marked volume.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ReplacementRejectsLegacyVolume(CancellationToken cancellationToken)
    {
        using var heldA = ListenPortPool.EndToEndTests.HoldPort();
        using var heldB = ListenPortPool.EndToEndTests.HoldPort();
        using var heldLeg = ListenPortPool.EndToEndTests.HoldPort();
        using var dir = new TempDirectory("squirix-e2e-package-version");
        ClusterNode[] baseTopology = [new("nodeA", heldA.HttpUri), new("nodeB", heldB.HttpUri)];
        var dirB = PathKit.Combine(dir, "nodeB");
        await using var cluster = TestCluster<ClusterStartOptions>.Create(baseTopology);

        // Control case: homogeneous peers activate the RF=2 topology and serve traffic.
        _ = await cluster.StartNodeAsync("nodeA", new ClusterStartOptions { ReplicaCount = 2, DataDir = PathKit.Combine(dir, "nodeA") }, cancellationToken);
        _ = await cluster.StartNodeAsync("nodeB", new ClusterStartOptions { ReplicaCount = 2, DataDir = dirB }, cancellationToken);
        _ = await Assert.That(cluster["nodeA"].HasInterNodeMtlsListener).IsTrue();
        _ = await Assert.That(cluster["nodeB"].HasInterNodeMtlsListener).IsTrue();
        await using var client = await LoopbackConnect.ConnectAsync(heldA.HttpUri, cancellationToken);
        var cache = await client.GetCacheAsync<string>("package-version", cancellationToken);
        await cache.SetAsync("homogeneous", "ready", cancellationToken: cancellationToken);
        _ = await Assert.That((await cache.GetValueAsync("homogeneous", cancellationToken)).Value).IsEqualTo("ready");

        // nodeB is stopped to free dirB for the legacy restart below.
        await cluster.StopNodeAsync("nodeB");

        await File.WriteAllBytesAsync(Path.Join(dirB, "topology.stamp"), [], cancellationToken);
        ClusterNode[] newTopology = [new("nodeLegacy", heldLeg.HttpUri), new("nodeB", heldB.HttpUri)];
        var exception = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException, ITestNodeHost>(
            cluster.StartNodeAsync(new ClusterNode("nodeLegacy", heldLeg.HttpUri), newTopology, new ClusterStartOptions { ReplicaCount = 2, DataDir = dirB }, cancellationToken),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);

        _ = await Assert.That(exception.Message).IsEqualTo("Legacy topology stamp found. Use a fresh volume.");
    }
}
