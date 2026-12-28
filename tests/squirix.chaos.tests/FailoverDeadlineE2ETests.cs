using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Testing.ClusterHosting.Fixtures;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.ChaosTests;

/// <summary>End-to-end coverage for bootstrap failover under a single absolute deadline.</summary>
[Explicit]
[Property("Suite", "ClientChaos")]
public sealed class FailoverDeadlineE2ETests
{
    /// <summary>Failover to the surviving endpoint completes within one absolute deadline after peer loss.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task FailoverRespectsOneAbsoluteDeadline(CancellationToken cancellationToken)
    {
        await using var cluster = await HostedCluster.StartTwoNodeAsync(nameof(FailoverRespectsOneAbsoluteDeadline), cancellationToken: cancellationToken);
        var uriA = cluster.GetUri("nodeA");
        var uriB = cluster.GetUri("nodeB");
        var key = KeyOwnerHelper.TwoNode.FindKeyOwnedBy("default", "nodeB", "failover-deadline");

        await using var client = await LoopbackConnect.ConnectAsync(uriA, uriB, cancellationToken);

        var cache = await client.GetCacheAsync<string>("default", cancellationToken);
        await cache.SetAsync(key, "before-loss", cancellationToken: cancellationToken);

        await cluster.StopNodeAsync("nodeA");

        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(20));
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, deadline.Token);

        var value = await cache.GetValueAsync(key, linked.Token);
        _ = await Assert.That(value.Found).IsTrue();
        _ = await Assert.That(value.Value).IsEqualTo("before-loss");
    }
}
