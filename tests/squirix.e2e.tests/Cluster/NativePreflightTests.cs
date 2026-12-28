using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Client;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Hosting;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Networking;
using Squirix.Testing.ClusterHosting.Cluster;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.E2ETests.Cluster;

/// <summary>Verifies the public native client retries a known pre-append refusal within its original route.</summary>
public sealed class NativePreflightTests
{
    /// <summary>A conditional insertion executes exactly once after definite preflight refusals without a leadership change.</summary>
    /// <param name="refusals">The number of attempts to refuse before append.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(1)]
    [Arguments(2)]
    [Timeout(75_000)]
    public async Task DefiniteRefusalRetriesSameRoute(int refusals, CancellationToken token)
    {
        using var a = ListenPortPool.EndToEndTests.HoldPort();
        using var b = ListenPortPool.EndToEndTests.HoldPort();
        using var c = ListenPortPool.EndToEndTests.HoldPort();
        using var respA = ListenPortPool.EndToEndTests.HoldPort();
        using var respB = ListenPortPool.EndToEndTests.HoldPort();
        using var respC = ListenPortPool.EndToEndTests.HoldPort();
        ClusterNode[] nodes = [new("n1", a.HttpUri), new("n2", b.HttpUri), new("n3", c.HttpUri)];
        Uri[] redis = [SecureResp(respA.HttpUri), SecureResp(respB.HttpUri), SecureResp(respC.HttpUri)];
        respA.Dispose();
        respB.Dispose();
        respC.Dispose();
        using var directory = new TempDirectory("native-preflight-retry");
        var fault = new NativePreflightRefusal(refusals);
        await using var cluster = TestCluster<ClusterStartOptions>.CreateDynamic(nodes, redis);
        _ = await cluster.StartAllAsync(
            node => new ClusterStartOptions
            {
                ReplicaCount = 3,
                AutomaticFailoverEnabled = true,
                QuorumReadsEnabled = true,
                DataDir = Path.Join(directory, node),
                ServicesConfigure = services => fault.Register(services, node),
            },
            cancellationToken: token);
        var seed = a.HttpUri;
        await DynamicTopologyProbe.WaitForServingGroupsAsync(seed, 3, token);
        const string key = "conditional-retry";
        var (group, epoch, voters) = await DynamicTopologyProbe.ReadOwnershipAsync(seed, key, 1, token);
        var probe = new ClusterLeaderProbe<ClusterStartOptions>(cluster);
        var (leader, term) = await probe.WaitForStableLeaderAsync(group, voters, TimeSpan.FromSeconds(20), token);

        // A retry refreshes from every voter. Public discovery may still cache a route from bootstrap.
        var before = (Endpoint: cluster[leader].Uri, Term: term);
        foreach (var node in nodes)
        {
            await (node.Uri, Before: before).WaitUntilValueAsync(
                static async (state, stopping) => await DynamicTopologyProbe.FindLeaderAsync(state.Uri, key, 1, null, stopping) == state.Before,
                token);
        }

        var options = new SquirixClientOptions();
        options.Endpoints.Add(seed);
        await using var client = await SquirixClient.ConnectAsync(options, LoopbackHttp.CreateTlsOptions(), token);
        var cache = await client.GetCacheAsync<string>("native-preflight", token);
        _ = await Assert.That((await cache.GetValueAsync(key, token)).Found).IsFalse();
        var attempts = new List<Activity>();
        bool created;
        using (var probeActivity = new Activity("native-preflight"))
        using (NativeRouteTrace.Listen(probeActivity, attempts.Add))
            created = await cache.TryAddAsync(key, "confirmed-once", cancellationToken: token);

        _ = await Assert.That(created).IsTrue();
        _ = await Assert.That(fault.Calls).IsEqualTo(refusals + 1);
        await VerifyAttemptsAsync(attempts, refusals, group, term);
        _ = await Assert.That(await fault.IsSingleOperationOnAsync((leader, before.Endpoint, term), (group, epoch), key, token)).IsTrue();
        _ = await Assert.That(await DynamicTopologyProbe.FindLeaderAsync(seed, key, 1, null, token)).IsEqualTo(before);
        _ = await Assert.That((await cache.GetValueAsync(key, token)).Value).IsEqualTo("confirmed-once");
    }

    private static Uri SecureResp(Uri address) => new UriBuilder(address) { Scheme = "rediss" }.Uri;

    private static async Task VerifyAttemptsAsync(List<Activity> attempts, int refusals, string group, ulong term)
    {
        _ = await Assert.That(attempts.Count).IsEqualTo(refusals + 1);
        for (var i = 0; i < attempts.Count; i++)
        {
            var attempt = attempts[i];
            _ = await Assert.That(attempt.GetTagItem("attempt") as string).IsEqualTo((i + 1).ToString(CultureInfo.InvariantCulture));
            _ = await Assert.That(attempt.GetTagItem("group") as string).IsEqualTo(group);
            _ = await Assert.That(attempt.GetTagItem("term") as string).IsEqualTo(term.ToString(CultureInfo.InvariantCulture));
            _ = await Assert.That(attempt.Status).IsEqualTo(i < refusals ? ActivityStatusCode.Error : ActivityStatusCode.Ok);
            if (i < refusals)
                _ = await Assert.That(attempt.StatusDescription).IsEqualTo("cluster_route_unavailable");
        }
    }
}
