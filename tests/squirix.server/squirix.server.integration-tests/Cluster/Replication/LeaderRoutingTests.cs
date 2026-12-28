using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.Core;
using Squirix.Server.Serialization.Wire;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Networking;
using Squirix.Server.TestKit.Replication;
using Squirix.Testing.ServerHosting.Cluster.Replication;
using Squirix.Testing.ServerHosting.Support;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using TUnit.Core.Enums;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>Checks owner routing and stale route refresh.</summary>
[ExecutionPriority(Priority.High)]
public sealed class LeaderRoutingTests : LeaderRoutingFixture
{
    /// <summary>Without automatic failover a write sent to another node is forwarded to the ring owner, as before leader routing.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task FlagOffRoutesToStaticOwner(CancellationToken cancellationToken)
    {
        await using var cluster = await StartClusterAsync(Nodes[0], Nodes[1], Nodes[2], Options("leader-routing-off", false), cancellationToken);
        var entry = cluster[Nodes[1]];
        _ = await Assert.That(Table(entry)).IsTypeOf<StaticLeaderTable>();

        var key = KeyOwnedByOwner(entry);
        using var channel = CreateBinaryChannel(entry.Uri);
        var client = new CacheWireClient(channel);
        await WarmUpAsync(client, KeyOwnedByOwner(entry, 1), cancellationToken);
        var request = new SetEntryAsyncRequest
        {
            OperationId = RpcOperationIdentity.New(),
            CacheName = CacheName,
            Key = key,
            Entry = new NodeCacheEntry<object?> { Value = "static", Version = 1 }.MapToWire(),
        };

        _ = await Assert.That(await Calls.SetAsync(client, request, cancellationToken)).IsNull();

        using var ownerChannel = CreateBinaryChannel(cluster[OwnerId].Uri);
        var owner = new CacheWireClient(ownerChannel);
        var read = await owner.GetValueAsync(new GetValueAsyncRequest { CacheName = CacheName, Key = key }, DateTime.UtcNow.Add(Bound), cancellationToken);
        _ = await Assert.That(read.Found).IsTrue();
    }

    /// <summary>
    /// An entry node whose table still names a follower as the leader forwards the write there; the follower refuses it as stale-owner naming
    /// the leader, and the entry node reroutes once to that leader, with the same operation id, where the write commits.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task StaleRouteReroutesOnceToLeader(CancellationToken cancellationToken)
    {
        var probe = new LeaderRouteProbe();
        await using var cluster = await StartClusterAsync(Nodes[0], Nodes[1], Nodes[2], Options("leader-reroute", true, probe.Register), cancellationToken);
        var leader = await LeaderAsync(cluster, Nodes, cancellationToken);
        var others = Array.FindAll(Nodes, id => !string.Equals(id, leader, StringComparison.Ordinal));
        var (follower, entry) = (others[0], others[1]);
        var term = 0UL;
        await cluster.WaitUntilAsync(nodes => Follows(nodes[follower], leader, out term) && Follows(nodes[entry], leader, out _), Bound, TimeProvider.System, cancellationToken);
        var key = KeyOwnedByOwner(cluster[entry]);
        using var channel = CreateBinaryChannel(cluster[entry].Uri);
        var client = new CacheWireClient(channel);
        await WarmUpAsync(client, KeyOwnedByOwner(cluster[entry], 1), cancellationToken);
        await WarmUpStaleRouteAsync(probe, (entry, new LeaderRoute(follower, term)), client, KeyOwnedByOwner(cluster[entry], 2), cancellationToken);
        probe.Arm(entry, OwnerId, new LeaderRoute(follower, term));

        var request = new SetEntryAsyncRequest
        {
            OperationId = RpcOperationIdentity.New(),
            CacheName = CacheName,
            Key = key,
            Entry = new NodeCacheEntry<object?> { Value = "rerouted", Version = 1 }.MapToWire(),
        };

        var refusal = await Calls.SetAsync(client, request, cancellationToken);

        _ = await Assert.That(refusal).IsNull().Because($"the reroute must reach the leader {leader}, not fail with '{refusal?.Message}'");
        _ = await Assert.That(probe.Refuted).IsTrue();
        var forwards = probe.Forwards();
        _ = await Assert.That(forwards.Length).IsEqualTo(2);
        _ = await Assert.That(forwards[0]).IsEqualTo((follower, request.OperationId));
        _ = await Assert.That(forwards[1]).IsEqualTo((leader, request.OperationId));
    }

    /// <summary>Sends one write through the stale route before the write under test, so the entry node already holds a connection to the follower.</summary>
    /// <remarks>
    /// The write under test is the first forward from the entry node to the follower, which opens that connection; on a loaded host its TLS
    /// handshake can outlast the per-attempt timeout of the forward, which ends the write as an ambiguous timeout instead of the refusal it
    /// expects. This write takes the same path and is sent again with the same operation id while it times out.
    /// </remarks>
    /// <param name="probe">The probe that pins the stale route; it is armed again for the write under test.</param>
    /// <param name="stale">The entry node and the stale route it is to report.</param>
    /// <param name="client">The client of the entry node.</param>
    /// <param name="key">A key of the owner group the write under test does not use.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    /// <returns>An asynchronous operation.</returns>
    private static async Task WarmUpStaleRouteAsync(
        LeaderRouteProbe probe,
        (string Entry, LeaderRoute Route) stale,
        CacheWireClient client,
        string key,
        CancellationToken cancellationToken)
    {
        probe.Arm(stale.Entry, OwnerId, stale.Route);
        var request = new SetEntryAsyncRequest
        {
            OperationId = RpcOperationIdentity.New(),
            CacheName = CacheName,
            Key = key,
            Entry = new NodeCacheEntry<object?> { Value = "warm-stale", Version = 1 }.MapToWire(),
        };

        var outcomes = new List<string>();
        ServerCallException? refusal;
        do
        {
            refusal = await Calls.SetAsync(client, request, cancellationToken);
            outcomes.Add(refusal == null ? "OK" : refusal.Message);
        }
        while (refusal is { StatusCode: FrameStatus.DeadlineExceeded } && outcomes.Count < MaxWrites);

        _ = await Assert.That(refusal).IsNull().Because($"the warm-up write through the stale route must commit; writes: {string.Join("; ", outcomes)}");
    }
}
