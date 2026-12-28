extern alias Sdk;

using System;
using System.Collections.Generic;
using System.Net;
using System.Net.Http;
using System.Threading;
using System.Threading.Tasks;
using Sdk::Squirix;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Hosting;
using Squirix.Server.TestKit.Networking;
using Squirix.Testing.ClusterHosting.Fixtures;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.ChaosTests.Cache.MultiNode.Failover;

/// <summary>
/// A follower that restarts on an empty data directory holds unseeded copies until the leaders repair them (#1126): clients keep reading and
/// writing through the other members meanwhile, and the node reports ready again once every copy is repaired.
/// </summary>
[Explicit]
[Property("Suite", "ClientChaos")]
public sealed class WipedFollowerTests
{
    private const string CacheName = "wiped-follower";

    /// <summary>The group under test, named after its owner; the test finds its leader at run time.</summary>
    private const string Group = "nodeA";

    /// <summary>The follower restarts without its data; the group serves through the survivors, and the restarted node is repaired and answers ready.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Timeout(120_000)]
    public async Task WipedFollowerIsRepaired(CancellationToken cancellationToken)
    {
        const string testName = nameof(WipedFollowerIsRepaired);
        await using var cluster = await HostedCluster.StartThreeNodeAsync(testName, FailoverSteps.Options(testName), true, cancellationToken);
        var probe = new ClusterLeaderProbe<ClusterStartOptions>(cluster.Cluster);
        var (leader, _) = await probe.WaitForStableLeaderAsync(Group, FailoverSteps.ThreeNodes, FailoverSteps.Bound, cancellationToken);
        var follower = FailoverSteps.Except(FailoverSteps.ThreeNodes, leader)[0];
        var survivors = FailoverSteps.Except(FailoverSteps.ThreeNodes, follower);
        var cache = await cluster.GetCacheAsync<long>(CacheName, survivors[0], cancellationToken);
        var key = FailoverSteps.KeysOf(CacheName, Group, "wiped", 1)[0];
        var attempts = new List<EventualAttempt>();
        await cache.SetAsync(key, 1L, cancellationToken: cancellationToken);

        await cluster.RestartWipedNodeAsync(follower, cancellationToken);
        await Eventually.SucceedsAsync(
            (Cache: cache, Key: key),
            static (s, token) => s.Cache.SetAsync(s.Key, 2L, cancellationToken: token),
            FailoverSteps.Bound,
            attempts,
            cancellationToken);
        var read = await Eventually.SucceedsAsync(
            (Cache: cache, Key: key),
            static (s, token) => s.Cache.GetValueAsync(s.Key, token),
            FailoverSteps.Bound,
            attempts,
            cancellationToken);
        await cluster.Cluster[follower].WaitUntilValueAsync(static (host, token) => host.ReplicaGroupsReadyAsync(token), FailoverSteps.Bound, cancellationToken);
        using var handler = LoopbackHttp.CreateHandler();
        using var invoker = new HttpMessageInvoker(handler, false);
        using var readiness = new HttpRequestMessage(HttpMethod.Get, new Uri(cluster.GetManagementUri(follower), "/health/ready"));
        using var ready = await invoker.SendAsync(readiness, cancellationToken);

        _ = await Assert.That(read).IsEqualTo(new CacheValueResult<long>(true, 2L)).Because(Eventually.Dump(attempts));
        _ = await Assert.That(ready.StatusCode).IsEqualTo(HttpStatusCode.OK);
    }
}
