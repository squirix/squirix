using System;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.Diagnostics;
using System.Security.Cryptography;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Core;
using Squirix.Server.Errors;
using Squirix.Server.Networking.Scurry;
using Squirix.Server.Serialization.Wire;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Hosting;
using Squirix.Server.TestKit.Networking;
using Squirix.Server.Utils;
using Squirix.Testing.ServerHosting.Cluster.Replication;
using Squirix.Testing.ServerHosting.Support;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using TUnit.Core.Enums;

namespace Squirix.ChaosTests.Cluster.Replication;

/// <summary>Checks forwarding through unavailable owners and leader changes.</summary>
[ExecutionPriority(Priority.High)]
public sealed class LeaderRoutingTests : LeaderRoutingFixture
{
    private const string EntryOutsideGroup = "node-d";

    /// <summary>The entry node of the silent-leader test, whose election jitter is pinned.</summary>
    private const string SilentEntry = "node-b";

    /// <summary>A jitter seed whose first sixteen draws for the owner group at <see cref="SilentMaxJitter" /> are at least twenty seconds.</summary>
    private const ulong SilentJitterSeed = 3944UL;

    /// <summary>Allows peer failure detection and scheduling delays on a loaded runner.</summary>
    private static readonly TimeSpan IdleSessionRetirementBound = TimeSpan.FromSeconds(33);

    /// <summary>The election timeout of the other members under <see cref="OwnerLeadsOptions" />, longer than the owner's plus the one-second jitter.</summary>
    private static readonly TimeSpan OthersElectionTimeout = TimeSpan.FromSeconds(6);

    /// <summary>
    /// The election timeout of the owner under <see cref="OwnerLeadsOptions" />: shorter than <see cref="OthersElectionTimeout" />, so a cut-off owner steps down before its
    /// successor is elected.
    /// </summary>
    private static readonly TimeSpan OwnerElectionTimeout = TimeSpan.FromSeconds(4);

    private static readonly TimeSpan SilentMaxJitter = TimeSpan.FromSeconds(40);

    /// <summary>Four nodes, three replicas: the group of the owner is the owner, node-b and node-c, so node-d serves no part of it.</summary>
    private static readonly string[] FourNodes = [OwnerId, "node-b", "node-c", EntryOutsideGroup];

    /// <summary>
    /// With four nodes and three replicas, the owner of a group leads it and its host goes down without refusing connections: every dial
    /// towards it hangs. Once another member leads, a write sent to the node outside the group reaches the new leader: the dial bound ends each
    /// dial to the owner as a connect failure, so the entry node falls back to another member. A forward that reached the new leader can still
    /// outlast its timeout while the leader commits on a loaded host; that is ambiguous, so the write is sent again with the same operation id,
    /// as the client library does. A dial that hung instead would time out every write and never let the entry node learn the new leader.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    [Timeout(120_000)]
    [ExecutionPriority(Priority.Critical)]
    public async Task BlackHoledOwnerReachesNewLeader(CancellationToken cancellationToken)
    {
        var topology = new ClusterNode[FourNodes.Length];
        for (var i = 0; i < topology.Length; i++)
            topology[i] = new ClusterNode(FourNodes[i], GetNextHttpUri());

        await using var fabric = new PartitionFabric();
        await using var cluster = await StartClusterAsync(topology, OwnerLeadsOptions("leader-routing-black-hole", fabric, true), cancellationToken);
        _ = await Assert.That(await LeaderAsync(cluster, Nodes, cancellationToken)).IsEqualTo(OwnerId);
        var key = KeyOwnedByOwner(cluster[EntryOutsideGroup]);
        using var channel = CreateBinaryChannel(cluster[EntryOutsideGroup].Uri);
        var client = new CacheWireClient(channel);
        var request = new SetEntryAsyncRequest
        {
            OperationId = RpcOperationIdentity.New(),
            CacheName = CacheName,
            Key = key,
            Entry = new NodeCacheEntry<object?> { Value = "black-hole", Version = 1 }.MapToWire(),
        };

        await cluster.StopNodeAsync(OwnerId);
        await fabric.BlackHoleAsync(OwnerId);
        string[] survivors = [Nodes[1], Nodes[2]];
        var leader = await LeaderAsync(cluster, survivors, cancellationToken);
        var follower = Array.Find(survivors, id => !string.Equals(id, leader, StringComparison.Ordinal))!;
        await (cluster, follower, leader).WaitUntilAsync(static s => Follows(s.cluster[s.follower], s.leader, out _), Bound, TimeProvider.System, cancellationToken);

        var outcomes = new List<string>();
        ServerCallException? refusal;
        do
        {
            var started = Stopwatch.GetTimestamp();
            refusal = await Calls.SetAsync(client, request, cancellationToken);
            outcomes.Add($"{(refusal == null ? "OK" : refusal.Message)} in {Stopwatch.GetElapsedTime(started).TotalMilliseconds:F0} ms");
        }
        while (refusal is { StatusCode: FrameStatus.Unavailable or FrameStatus.DeadlineExceeded } && outcomes.Count < MaxWrites);

        var writes = string.Join("; ", outcomes);
        _ = await Assert.That(refusal).IsNull().Because($"the write through {EntryOutsideGroup} must reach the new leader {leader}; writes: {writes}");
        _ = await Assert.That((Table(cluster[EntryOutsideGroup]).TryGetLearnedLeader(OwnerId, out var learned), learned.NodeId)).IsEqualTo((true, leader));
        fabric.HealAll();
    }

    /// <summary>
    /// With four nodes and three replicas, the owner of a group leads it and is then cut off from the other members, while the node outside
    /// the group still reaches it. The others elect a leader and the owner answers that it has none: a write sent to the node outside the group
    /// falls back from the owner to another member, the entry node learns the new leader, and the write commits there (#1104).
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    [Timeout(120_000)]
    public async Task CutOffOwnerReachesNewLeader(CancellationToken cancellationToken)
    {
        var topology = new ClusterNode[FourNodes.Length];
        for (var i = 0; i < topology.Length; i++)
            topology[i] = new ClusterNode(FourNodes[i], GetNextHttpUri());

        await using var fabric = new PartitionFabric();
        await using var cluster = await StartClusterAsync(topology, OwnerLeadsOptions("leader-routing-cut-off", fabric), cancellationToken);
        _ = await Assert.That(await LeaderAsync(cluster, Nodes, cancellationToken)).IsEqualTo(OwnerId);
        var key = KeyOwnedByOwner(cluster[EntryOutsideGroup]);
        using var channel = CreateBinaryChannel(cluster[EntryOutsideGroup].Uri);
        var client = new CacheWireClient(channel);
        var request = Calls.Write(key, "cut-off");

        string[] survivors = [Nodes[1], Nodes[2]];
        await Task.WhenAll(fabric.PartitionAsync(OwnerId, survivors[0]), fabric.PartitionAsync(OwnerId, survivors[1]));
        var leader = await LeaderAsync(cluster, survivors, cancellationToken);
        await cluster.WaitUntilAsync(static nodes => !Table(nodes[OwnerId]).HasLocalAuthority(OwnerId, out _), Bound, TimeProvider.System, cancellationToken);

        // The owner may still be stepping down when the first write reaches it; the write is sent again with the same operation id, as the
        // client library does.
        var outcomes = new List<string>();
        ServerCallException? refusal;
        do
        {
            var started = Stopwatch.GetTimestamp();
            refusal = await Calls.SetAsync(client, request, cancellationToken);
            outcomes.Add($"{(refusal == null ? "OK" : refusal.Message)} in {Stopwatch.GetElapsedTime(started).TotalMilliseconds:F0} ms");
        }
        while (refusal is { StatusCode: FrameStatus.Unavailable or FrameStatus.DeadlineExceeded } && outcomes.Count < MaxWrites);

        _ = await Assert.That(refusal).IsNull().Because($"the write through {EntryOutsideGroup} must reach the new leader {leader}; writes: {string.Join("; ", outcomes)}");
        _ = await Assert.That((Table(cluster[EntryOutsideGroup]).TryGetLearnedLeader(OwnerId, out var learned), learned.NodeId)).IsEqualTo((true, leader));
    }

    /// <summary>
    /// Once the leader of the owner group stops and another node leads it, a write sent to the third node goes to the new leader and
    /// succeeds there, whether or not that leader owns the key on the ring.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    public async Task EntryRoutesWriteToElectedLeader(CancellationToken cancellationToken)
    {
        await using var cluster = await StartClusterAsync(Nodes[0], Nodes[1], Nodes[2], Options("leader-routing", true, null, true), cancellationToken);
        var first = await LeaderAsync(cluster, Nodes, cancellationToken);
        await cluster.StopNodeAsync(first);
        var others = TestNodeIds.Without(Nodes, first);
        var second = await LeaderAsync(cluster, others, cancellationToken);
        var entry = Array.Find(others, id => !string.Equals(id, second, StringComparison.Ordinal))!;
        await cluster.WaitUntilAsync(
            nodes => Table(nodes[entry]).TryGetLeader(OwnerId, out var route) && string.Equals(route.NodeId, second, StringComparison.Ordinal),
            Bound,
            TimeProvider.System,
            cancellationToken);

        var key = KeyOwnedByOwner(cluster[entry]);
        using var channel = CreateBinaryChannel(cluster[entry].Uri);
        var client = new CacheWireClient(channel);
        await WarmUpAsync(client, KeyOwnedByOwner(cluster[entry], 1), cancellationToken);
        var request = new SetEntryAsyncRequest
        {
            OperationId = RpcOperationIdentity.New(),
            CacheName = CacheName,
            Key = key,
            Entry = new NodeCacheEntry<object?> { Value = "routed", Version = 1 }.MapToWire(),
        };

        var refusal = await Calls.SetAsync(client, request, cancellationToken);

        _ = await Assert.That(refusal).IsNull().Because($"the write must reach the elected leader {second}, not fail with '{refusal?.Message}'");
        var read = await client.GetValueAsync(new GetValueAsyncRequest { CacheName = CacheName, Key = key }, DateTime.UtcNow.Add(Bound), cancellationToken);
        _ = await Assert.That(read.Found).IsTrue();
    }

    /// <summary>
    /// With four nodes and three replicas, the owner of a group leads it and stops; a client that only reaches the node outside the group
    /// keeps sending the same write, as the client library retries, until it succeeds: the entry node falls back from the unreachable owner
    /// to another member, learns the new leader, and the write commits there within a few attempts.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    [Timeout(120_000)]
    public async Task NonMemberEntryReachesLeader(CancellationToken cancellationToken)
    {
        var topology = new ClusterNode[FourNodes.Length];
        for (var i = 0; i < topology.Length; i++)
            topology[i] = new ClusterNode(FourNodes[i], GetNextHttpUri());

        await using var fabric = new PartitionFabric();
        await using var cluster = await StartClusterAsync(topology, OwnerLeadsOptions("leader-routing-non-member", fabric, true), cancellationToken);
        _ = await Assert.That(await LeaderAsync(cluster, Nodes, cancellationToken)).IsEqualTo(OwnerId);
        var key = KeyOwnedByOwner(cluster[EntryOutsideGroup]);
        using var channel = CreateBinaryChannel(cluster[EntryOutsideGroup].Uri);
        var client = new CacheWireClient(channel);
        var request = new SetEntryAsyncRequest
        {
            OperationId = RpcOperationIdentity.New(),
            CacheName = CacheName,
            Key = key,
            Entry = new NodeCacheEntry<object?> { Value = "outside", Version = 1 }.MapToWire(),
        };

        // A refused loopback connect takes about two seconds on Windows and can outlast the per-attempt timeout of a forward, which is ambiguous
        // and never rerouted; resetting every dial towards the stopped owner makes its unreachability prompt on every platform. A forward that
        // did reach the new leader can still outlast that timeout while the leader commits on a loaded host; it is ambiguous too, so the write
        // is sent again with the same operation id, as the client library does.
        await cluster.StopNodeAsync(OwnerId);
        await fabric.IsolateAsync(OwnerId);
        string[] survivors = [Nodes[1], Nodes[2]];
        var outcomes = new List<string>();
        ServerCallException? refusal;
        do
        {
            var started = Stopwatch.GetTimestamp();
            refusal = await Calls.SetAsync(client, request, cancellationToken);
            outcomes.Add($"{(refusal == null ? "OK" : refusal.Message)} in {Stopwatch.GetElapsedTime(started).TotalMilliseconds:F0} ms");
            if (refusal is { StatusCode: FrameStatus.Unavailable or FrameStatus.DeadlineExceeded })
                _ = await LeaderAsync(cluster, survivors, cancellationToken);
        }
        while (refusal is { StatusCode: FrameStatus.Unavailable or FrameStatus.DeadlineExceeded } && outcomes.Count < MaxWrites);

        _ = await Assert.That(refusal).IsNull().Because($"the write through {EntryOutsideGroup} must reach the new leader; writes: {string.Join("; ", outcomes)}");
        var leader = await LeaderAsync(cluster, survivors, cancellationToken);
        _ = await Assert.That((Table(cluster[EntryOutsideGroup]).TryGetLearnedLeader(OwnerId, out var learned), learned.NodeId)).IsEqualTo((true, leader));
        var read = await client.GetValueAsync(new GetValueAsyncRequest { CacheName = CacheName, Key = key }, DateTime.UtcNow.Add(Bound), cancellationToken);
        _ = await Assert.That(read.Found).IsTrue();
    }

    /// <summary>
    /// A follower whose leader stopped stops naming it once it heard nothing from it for an election timeout, even though no election can
    /// finish and the follower itself will not campaign for a long time: a write entering through it waits for the next leader instead of
    /// dialing the stopped one. The test pins the path where the third node, caught up with the stopped leader, wins the next election; the
    /// parked write is released when that node is named, may be refused by it until its authority is committed, and is sent again once it
    /// has authority.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    [Timeout(180_000)]
    [ExecutionPriority(Priority.Critical)]
    public async Task SilentLeaderIsNotDialed(CancellationToken cancellationToken)
    {
        await AssertSilentSeedAsync();

        var topology = new ClusterNode[Nodes.Length];
        for (var i = 0; i < topology.Length; i++)
            topology[i] = new ClusterNode(Nodes[i], GetNextHttpUri());

        var probe = new LeaderRouteProbe();
        await using var fabric = new PartitionFabric();
        await using var cluster = await StartClusterAsync(topology, SilentLeaderOptions("leader-routing-silent-leader", fabric, probe), cancellationToken);
        var leader = await LeaderAsync(cluster, Nodes, cancellationToken);
        _ = await Assert.That(leader).IsNotEqualTo(SilentEntry);
        var third = Array.Find(Nodes, id => !string.Equals(id, leader, StringComparison.Ordinal) && !string.Equals(id, SilentEntry, StringComparison.Ordinal))!;
        await (cluster, leader).WaitUntilAsync(static s => Follows(s.cluster[SilentEntry], s.leader, out _), Bound, TimeProvider.System, cancellationToken);
        var key = KeyOwnedByOwner(cluster[SilentEntry]);
        using var channel = CreateBinaryChannel(cluster[SilentEntry].Uri);
        var client = new CacheWireClient(channel);
        await WarmUpAsync(client, KeyOwnedByOwner(cluster[SilentEntry], 1), cancellationToken);
        await AwaitCaughtUpAsync(cluster[leader], cluster[third], cancellationToken);

        // The entry node and the third node cannot reach each other, so no election can finish while the leader is gone.
        fabric.HoldDirection(SilentEntry, third);
        fabric.HoldDirection(third, SilentEntry);
        await fabric.BlackHoleAsync(leader);
        await cluster.StopNodeAsync(leader);
        var state = cluster[SilentEntry].GetRequiredService<ReplicaGroupRegistry>().StateFor(OwnerId);
        await state.WaitUntilAsync(static s => !s.ObserveStatus().HasMajorityContact, Bound, state.Clock, cancellationToken);

        _ = await Assert.That(Table(cluster[SilentEntry]).TryGetLeader(OwnerId, out _)).IsFalse().Because($"{SilentEntry} must not name the silent leader {leader}");

        probe.Record(SilentEntry, OwnerId);
        var write = Calls.Write(key, "silent-leader");
        var pending = Calls.SetAsync(client, write, cancellationToken);
        fabric.ReleaseDirection(SilentEntry, third);
        fabric.ReleaseDirection(third, SilentEntry);
        var (refusal, outcomes) = await ResendAsync(cluster, client, write, await pending, [SilentEntry, third], cancellationToken);
        var writes = string.Join("; ", outcomes);
        _ = await Assert.That(refusal).IsNull().Because($"the write through {SilentEntry} must reach the new leader; writes: {writes}");
        _ = await Assert.That(outcomes.Contains(ServerOpContract.OwnerUnreachableDetail)).IsFalse().Because($"writes: {writes}");
        var dialed = false;
        foreach (var (target, _) in probe.Forwards())
        {
            if (string.Equals(target, leader, StringComparison.Ordinal))
            {
                dialed = true;
                break;
            }
        }

        _ = await Assert.That(dialed).IsFalse().Because($"{SilentEntry} must not forward to the stopped leader {leader}");
        fabric.HealAll();
    }

    /// <summary>
    /// With four nodes and three replicas, the host of the owner of a group goes silent without resetting the connection the entry node outside
    /// the group already holds to it. The native peer pool retires the idle session. Once another member leads, a write sent to the
    /// entry node dials the owner anew, fails at the dial bound and falls back to the new leader.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    [Timeout(120_000)]
    [ExecutionPriority(Priority.Critical)]
    public async Task SilentOwnerReachesNewLeader(CancellationToken cancellationToken)
    {
        var topology = new ClusterNode[FourNodes.Length];
        for (var i = 0; i < topology.Length; i++)
            topology[i] = new ClusterNode(FourNodes[i], GetNextHttpUri());

        await using var fabric = new PartitionFabric();
        await using var cluster = await StartClusterAsync(topology, OwnerLeadsOptions("leader-routing-silent", fabric, true), cancellationToken);
        _ = await Assert.That(await LeaderAsync(cluster, Nodes, cancellationToken)).IsEqualTo(OwnerId);
        var key = KeyOwnedByOwner(cluster[EntryOutsideGroup]);
        using var channel = CreateBinaryChannel(cluster[EntryOutsideGroup].Uri);
        var client = new CacheWireClient(channel);
        await WarmUpAsync(client, KeyOwnedByOwner(cluster[EntryOutsideGroup], 1), cancellationToken);

        var entryPool = ThrowHelper.Required(
            await Assert.That(cluster[EntryOutsideGroup].GetRequiredService<IServerClientPool>()).IsTypeOf<ServerClientPool>(),
            "The entry node must use the transport pool.");
        var openBefore = entryPool.OpenConnections;

        // The owner's host dies: nothing it sends is delivered, nothing sent to it is answered, and no connection is reset.
        string[] survivors = [Nodes[1], Nodes[2]];
        fabric.BlackHoleSilently(OwnerId);
        foreach (var survivor in survivors)
        {
            fabric.HoldDirection(OwnerId, survivor);
            fabric.HoldDirection(survivor, OwnerId);
        }

        // Wait for the native pool to retire an idle session before sending the next write.
        await (entryPool, openBefore).WaitUntilAsync(static s => s.entryPool.OpenConnections < s.openBefore, IdleSessionRetirementBound, TimeProvider.System, cancellationToken);

        var leader = await LeaderAsync(cluster, survivors, cancellationToken);
        var follower = Array.Find(survivors, id => !string.Equals(id, leader, StringComparison.Ordinal))!;
        await (cluster, follower, leader).WaitUntilAsync(static s => Follows(s.cluster[s.follower], s.leader, out _), Bound, TimeProvider.System, cancellationToken);

        // With the dead connection gone, a write dials anew: it fails at the default dial bound and takes the new leader, and at worst one
        // more attempt follows the leader the entry node learns. The bound is the per-attempt timeout (three seconds) of such a failed attempt
        // plus the dial bound, twice, plus slack for a loaded host.
        // Every attempt resends the same write, as a client retry does, so a refused attempt that reached a node is not applied twice. A forward
        // that reached the new leader can still outlast its timeout while the leader commits on a loaded host, so a timeout is sent again too; a
        // write that waited out the dead connection instead would time out on every send.
        var write = Calls.Write(key, "silent");
        var outcomes = new List<string>();
        var started = Stopwatch.GetTimestamp();
        ServerCallException? refusal;
        do
        {
            var attempt = Stopwatch.GetTimestamp();
            refusal = await Calls.SetAsync(client, write, cancellationToken);
            outcomes.Add($"{(refusal == null ? "OK" : refusal.Message)} in {Stopwatch.GetElapsedTime(attempt).TotalMilliseconds:F0} ms");
        }
        while (refusal is { StatusCode: FrameStatus.Unavailable or FrameStatus.DeadlineExceeded } && outcomes.Count < MaxWrites);

        var elapsed = Stopwatch.GetElapsedTime(started);
        var writes = string.Join("; ", outcomes);
        _ = await Assert.That(refusal).IsNull().Because($"the write through {EntryOutsideGroup} must reach the new leader {leader}; writes: {writes}");
        _ = await Assert.That(elapsed).IsLessThanOrEqualTo(TimeSpan.FromSeconds(15)).Because($"writes: {writes}");
        _ = await Assert.That((Table(cluster[EntryOutsideGroup]).TryGetLearnedLeader(OwnerId, out var learned), learned.NodeId)).IsEqualTo((true, leader));
        fabric.HealAll();
    }

    /// <summary>Checks that the pinned seed of the entry node draws only long jitters, so it does not campaign during the silent-leader test.</summary>
    /// <returns>An asynchronous operation.</returns>
    private static async Task AssertSilentSeedAsync()
    {
        var jitter = new ElectionJitter(SilentJitterSeed, OwnerId);
        for (var i = 0; i < 16; i++)
            _ = await Assert.That(jitter.Next(SilentMaxJitter)).IsGreaterThanOrEqualTo(TimeSpan.FromSeconds(20));
    }

    /// <summary>Waits until a follower holds every entry the leader holds in the owner group log.</summary>
    /// <param name="leader">The leader.</param>
    /// <param name="follower">The follower.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    /// <returns>An asynchronous operation.</returns>
    /// <exception cref="TimeoutException">The follower did not catch up within <see cref="LeaderRoutingFixture.Bound" />.</exception>
    private static Task AwaitCaughtUpAsync(ITestNodeHost leader, ITestNodeHost follower, CancellationToken cancellationToken)
    {
        _ = leader.GetRequiredService<ReplicaGroupRegistry>().TryGetLog(OwnerId, out var leaderLog);
        _ = follower.GetRequiredService<ReplicaGroupRegistry>().TryGetLog(OwnerId, out var followerLog);
        return (Leader: leaderLog!, Follower: followerLog!).WaitUntilValueAsync(
            static async (logs, token) => (await logs.Follower.GetStatusAsync(token)).LastLogIndex >= (await logs.Leader.GetStatusAsync(token)).LastLogIndex,
            Bound,
            cancellationToken);
    }

    /// <summary>
    /// Options under which the owner leads its group from the start, in the term that belongs to it alone, and the others elect a successor
    /// well within <see cref="LeaderRoutingFixture.Bound" /> once it stops: no sooner than <see cref="OthersElectionTimeout" /> after the owner went silent, or
    /// <see cref="LeaderRoutingFixture.ShortElectionTimeout" /> when the owner stops instead of being cut off.
    /// </summary>
    /// <remarks>
    /// The election timeout of a leader is also how long it waits for a majority to answer before it steps down. With one second the owner
    /// gave up its first term when the followers of a loaded runner were slow to answer just after start (#1111); four seconds, after the
    /// grace of one more window from its election, leave them eight. It stays below the others' timeout, so an owner that is cut off still
    /// steps down before the others elect its successor.
    /// </remarks>
    /// <param name="scope">The persistence scope.</param>
    /// <param name="fabric">The fabric the nodes dial each other through.</param>
    /// <param name="ownerStops">Whether the owner stops instead of being cut off, which lets the others campaign sooner.</param>
    /// <returns>The options.</returns>
    private static IntegrationStartOptions OwnerLeadsOptions(string scope, PartitionFabric fabric, bool ownerStops = false) => new()
    {
        ReplicaCount = 3,
        UsePersistence = true,
        CleanTestDir = true,
        ExtraScope = scope,
        AutomaticFailoverEnabled = true,
        QuorumReadsEnabled = true,
        PartitionFabric = fabric,
        ServicesConfigure = services =>
        {
            var others = ownerStops ? ShortElectionTimeout : OthersElectionTimeout;
            _ = services.AddSingleton(sp => new ElectionTimerOptions
            {
                ElectionTimeout = string.Equals(sp.GetRequiredService<TopologyOptions>().NodeId, OwnerId, StringComparison.Ordinal) ? OwnerElectionTimeout : others,
                HeartbeatInterval = TimeSpan.FromMilliseconds(250),
                MaxJitter = TimeSpan.FromSeconds(1),
                VoteRpcTimeout = TimeSpan.FromSeconds(2),
            });
        },
    };

    /// <summary>
    /// Waits for a parked write and sends it again with the same operation id while it is refused as unavailable or times out, each time after a
    /// survivor has authority over the owner group.
    /// </summary>
    /// <param name="cluster">The cluster.</param>
    /// <param name="client">The client of the entry node.</param>
    /// <param name="write">The write.</param>
    /// <param name="first">The refusal of the write already sent, or <see langword="null" /> when it succeeded.</param>
    /// <param name="survivors">The running nodes that may lead.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    /// <returns>The last refusal, or <see langword="null" /> when the write succeeded, and the outcome of every send.</returns>
    /// <remarks>A forward that reached the new leader can outlast its timeout while the leader commits on a loaded host, so a timeout is sent again too.</remarks>
    private static async Task<(ServerCallException? Refusal, List<string> Outcomes)> ResendAsync(
        TestCluster<IntegrationStartOptions> cluster,
        CacheWireClient client,
        SetEntryAsyncRequest write,
        ServerCallException? first,
        string[] survivors,
        CancellationToken cancellationToken)
    {
        var outcomes = new List<string>();
        var refusal = first;
        outcomes.Add(refusal == null ? "OK" : refusal.Message);
        while (refusal is { StatusCode: FrameStatus.Unavailable or FrameStatus.DeadlineExceeded } && outcomes.Count < MaxWrites)
        {
            _ = await LeaderAsync(cluster, survivors, cancellationToken);
            refusal = await Calls.SetAsync(client, write, cancellationToken);
            outcomes.Add(refusal == null ? "OK" : refusal.Message);
        }

        return (refusal, outcomes);
    }

    /// <summary>
    /// Options under which the owner wins the first election of its group and the entry node of the silent-leader test, which has a short
    /// election timeout but a very long jitter, does not campaign for a long time.
    /// </summary>
    /// <param name="scope">The persistence scope.</param>
    /// <param name="fabric">The fabric the nodes dial each other through.</param>
    /// <param name="probe">The probe that records the forwards of the entry node.</param>
    /// <returns>The options.</returns>
    private static IntegrationStartOptions SilentLeaderOptions(string scope, PartitionFabric fabric, LeaderRouteProbe probe) => new()
    {
        ReplicaCount = 3,
        UsePersistence = true,
        CleanTestDir = true,
        ExtraScope = scope,
        AutomaticFailoverEnabled = true,
        QuorumReadsEnabled = true,
        PartitionFabric = fabric,
        ServicesConfigure = services =>
        {
            _ = services.AddSingleton(static sp =>
            {
                var nodeId = sp.GetRequiredService<TopologyOptions>().NodeId;
                var entry = string.Equals(nodeId, SilentEntry, StringComparison.Ordinal);
                var election = string.Equals(nodeId, OwnerId, StringComparison.Ordinal) ? OwnerElectionTimeout : ShortElectionTimeout;
                return new ElectionTimerOptions
                {
                    ElectionTimeout = entry ? TimeSpan.FromSeconds(2) : election,
                    HeartbeatInterval = TimeSpan.FromMilliseconds(250),
                    MaxJitter = entry ? SilentMaxJitter : TimeSpan.FromSeconds(1),
                    VoteRpcTimeout = TimeSpan.FromSeconds(2),
                    LeaderWaitTimeoutOverride = entry ? TimeSpan.FromSeconds(30) : null,
                    JitterSeed = entry ? SilentJitterSeed : BinaryPrimitives.ReadUInt64LittleEndian(RandomNumberGenerator.GetBytes(sizeof(ulong))),
                };
            });
            probe.Register(services);
        },
    };
}
