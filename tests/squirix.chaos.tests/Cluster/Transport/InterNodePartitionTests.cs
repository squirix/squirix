using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.ChaosTests.Cluster.Replication;
using Squirix.Networking.Scurry;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.Core;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Hosting;
using Squirix.Server.TestKit.Networking;
using Squirix.Testing.ServerHosting.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.ChaosTests.Cluster.Transport;

/// <summary>A node cut off at the socket level stops serving internode traffic, the majority keeps writing, and healing the links restores the traffic.</summary>
public sealed class InterNodePartitionTests : NodeIntegrationTestBase
{
    private const string CacheName = "internode-partition";

    /// <summary>Isolating a node resets its internode connections and refuses new ones until the fabric heals, while the remaining majority still commits.</summary>
    /// <param name="cancellationToken">The test cancellation token; bounds the waits only.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    public async Task IsolatedNodeStopsAndResumesTraffic(CancellationToken cancellationToken)
    {
        await using var fabric = new PartitionFabric();
        var options = new IntegrationStartOptions { ReplicaCount = 3, UsePersistence = true, PartitionFabric = fabric, ExtraScope = CacheName };
        await using var cluster = await StartClusterAsync("node-a", "node-b", "node-c", options, cancellationToken);
        var nodeA = cluster["node-a"];
        await ReplicaGroupFollowers.AwaitVerifiedAsync(nodeA, cancellationToken);
        await ReplicaGroupFollowers.AwaitVerifiedAsync(cluster["node-c"], cancellationToken);

        var cache = nodeA.GetCache<StoredValue>(CacheName);
        var ownedKey = nodeA.FindKeyOwnedBy(CacheName, "node-a");
        await cache.SetEntryAsync(
            Guid.NewGuid().ToString("N"),
            new CacheKey(CacheName, ownedKey),
            new NodeCacheEntry<StoredValue> { Value = StoredValue.FromText("v") },
            cancellationToken);

        var toC = fabric["node-a", "node-c"];
        var fromC = fabric["node-c", "node-a"];
        var client = nodeA.GetRequiredService<IServerClientPool>().ForNode("node-c");
        var request = new GetValueAsyncRequest { CacheName = CacheName, Key = nodeA.FindKeyOwnedBy(CacheName, "node-c") };
        _ = await client.SendAsync(PeerOperation.GetValue, request, GetValueAsyncResponse.Parser, cancellationToken);
        _ = await Assert.That(toC.BytesForwarded(ProxyDirection.ClientToUpstream)).IsGreaterThan(0);

        await fabric.IsolateAsync("node-c");

        _ = await Assert.That(toC.ActiveConnections).IsEqualTo(0);
        _ = await Assert.That(fromC.ActiveConnections).IsEqualTo(0);

        // A pooled connection that was reset fails its request without a new dial; the next request dials the proxy and is reset there.
        var refusedBefore = toC.RefusedConnections;
        await ExpectUnavailableAsync(client, request, cancellationToken);
        while (toC.RefusedConnections == refusedBefore)
            await ExpectUnavailableAsync(client, request, cancellationToken);

        await cache.SetEntryAsync(
            Guid.NewGuid().ToString("N"),
            new CacheKey(CacheName, ownedKey),
            new NodeCacheEntry<StoredValue> { Value = StoredValue.FromText("majority") },
            cancellationToken);
        var majorityRead = await cache.GetValueAsync(new CacheKey(CacheName, ownedKey), cancellationToken);
        _ = await Assert.That(majorityRead.Found).IsTrue();

        var acceptedBefore = toC.AcceptedConnections;
        var forwardedBefore = toC.BytesForwarded(ProxyDirection.ClientToUpstream);
        fabric.HealAll();
        await GetValueWhenServedAsync(client, request, cancellationToken);

        _ = await Assert.That(toC.AcceptedConnections).IsGreaterThan(acceptedBefore);
        _ = await Assert.That(toC.BytesForwarded(ProxyDirection.ClientToUpstream)).IsGreaterThan(forwardedBefore);
    }

    /// <summary>Stopping a node drops every bridged link it takes part in, and the restarted node dials and serves through fresh handlers.</summary>
    /// <param name="cancellationToken">The test cancellation token; bounds the waits only.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    public async Task StoppedNodeLinksCloseAndRestart(CancellationToken cancellationToken)
    {
        await using var fabric = new PartitionFabric();
        var options = new IntegrationStartOptions { ReplicaCount = 3, UsePersistence = true, PartitionFabric = fabric, ExtraScope = CacheName };
        await using var cluster = await StartClusterAsync("node-a", "node-b", "node-c", options, cancellationToken);
        var nodeA = cluster["node-a"];
        await ReplicaGroupFollowers.AwaitVerifiedAsync(nodeA, cancellationToken);
        await ReplicaGroupFollowers.AwaitVerifiedAsync(cluster["node-c"], cancellationToken);

        var client = nodeA.GetRequiredService<IServerClientPool>().ForNode("node-c");
        var request = new GetValueAsyncRequest { CacheName = CacheName, Key = nodeA.FindKeyOwnedBy(CacheName, "node-c") };
        _ = await client.SendAsync(PeerOperation.GetValue, request, GetValueAsyncResponse.Parser, cancellationToken);
        var toC = fabric["node-a", "node-c"];
        _ = await Assert.That(toC.ActiveConnections).IsGreaterThan(0);

        // The node's own outbound links open on its first call to each peer.
        var nodeC = cluster["node-c"];
        foreach (var peer in new[] { "node-a", "node-b" })
        {
            _ = await nodeC.GetRequiredService<IServerClientPool>().ForNode(peer).SendAsync(
                PeerOperation.GetValue,
                new GetValueAsyncRequest { CacheName = CacheName, Key = nodeA.FindKeyOwnedBy(CacheName, peer) },
                GetValueAsyncResponse.Parser,
                cancellationToken);
        }

        _ = await Assert.That(fabric["node-c", "node-a"].ActiveConnections).IsGreaterThan(0);
        _ = await Assert.That(fabric["node-c", "node-b"].ActiveConnections).IsGreaterThan(0);

        await cluster.StopNodeAsync("node-c");

        await Task.WhenAll(
            toC.WaitForActiveConnectionsAsync(0, cancellationToken),
            fabric["node-b", "node-c"].WaitForActiveConnectionsAsync(0, cancellationToken),
            fabric["node-c", "node-a"].WaitForActiveConnectionsAsync(0, cancellationToken),
            fabric["node-c", "node-b"].WaitForActiveConnectionsAsync(0, cancellationToken)).WaitAsync(TimeSpan.FromSeconds(10), TimeProvider.System, cancellationToken);

        var fromC = fabric["node-c", "node-a"];
        var acceptedBefore = fromC.AcceptedConnections;
        var restarted = await cluster.RestartNodeAsync("node-c", options, cancellationToken);
        await ReplicaGroupFollowers.AwaitVerifiedAsync(cluster["node-c"], cancellationToken);
        await GetValueWhenServedAsync(client, request, cancellationToken);

        var fromRestarted = restarted.GetRequiredService<IServerClientPool>().ForNode("node-a");
        _ = await fromRestarted.SendAsync(
            PeerOperation.GetValue,
            new GetValueAsyncRequest { CacheName = CacheName, Key = nodeA.FindKeyOwnedBy(CacheName, "node-a") },
            GetValueAsyncResponse.Parser,
            cancellationToken);
        _ = await Assert.That(fromC.AcceptedConnections).IsGreaterThan(acceptedBefore);
    }

    private static async Task ExpectUnavailableAsync(IPeerClient client, GetValueAsyncRequest request, CancellationToken cancellationToken)
    {
        var refused = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(
            client.SendAsync(PeerOperation.GetValue, request, GetValueAsyncResponse.Parser, cancellationToken),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);
        _ = await Assert.That(refused.StatusCode).IsEqualTo(FrameStatus.Unavailable);
    }

    private static async Task GetValueWhenServedAsync(IPeerClient client, GetValueAsyncRequest request, CancellationToken cancellationToken)
    {
        // A request that still hit a reset connection fails once; every retry is a real dial, so the loop cannot spin hot and only the test token bounds it.
        while (true)
        {
            try
            {
                _ = await client.SendAsync(PeerOperation.GetValue, request, GetValueAsyncResponse.Parser, cancellationToken);
                return;
            }
            catch (ServerCallException exception) when (exception.StatusCode == FrameStatus.Unavailable)
            {
                // Retry: the link is healed, so a later dial is bridged.
            }
        }
    }
}
