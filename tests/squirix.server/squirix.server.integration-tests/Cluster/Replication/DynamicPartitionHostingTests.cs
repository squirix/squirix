using System;
using System.Globalization;
using System.IO;
using System.Net;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Composition;
using Squirix.Server.Errors;
using Squirix.Server.IntegrationTests.Support;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Hosting;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Networking;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using TUnit.Core.Enums;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>Exercises both client protocols while the peer sockets of live dynamic voters are partitioned.</summary>
[ExecutionPriority(Priority.High)]
public sealed class DynamicPartitionHostingTests : NodeIntegrationTestBase
{
    private const string Cache = "native-partition";
    private const string Present = "partition-live-present";

    /// <summary>A connection lost before a response cannot establish minority safety.</summary>
    /// <param name="token">Test cancellation.</param>
    /// <exception cref="InvalidCastException">The TCP listener did not expose an IP endpoint.</exception>
    [Test]
    public async Task DisconnectedClientCannotProveRefusal(CancellationToken token)
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        if (listener.LocalEndpoint is not IPEndPoint endpoint)
            throw new InvalidCastException();
        using var channel = new PublicBinaryChannel(new UriBuilder(Uri.UriSchemeHttps, "127.0.0.1", endpoint.Port).Uri);
        var attempt = new CacheWireClient(channel).GetValueAsync(ReadRequest(Present), cancellationToken: token);
        using (var connection = await listener.AcceptTcpClientAsync(token))
            connection.Close();

        var failure = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(attempt, TimeSpan.FromSeconds(5), TimeProvider.System, token);
        _ = await Assert.That(failure.StatusCode).IsEqualTo(FrameStatus.Unavailable);
        _ = await Assert.That(PublicBinaryChannel.IsExplicitRefusal(failure)).IsFalse();
        var unknown = new ServerCallException(FrameStatus.Unavailable, ServerOpContract.CommitOutcomeUnknownDetail);
        _ = await Assert.That(PublicBinaryChannel.IsExplicitRefusal(unknown)).IsFalse();
    }

    /// <summary>Fences an isolated former leader and every voter without quorum while preserving observed values.</summary>
    /// <param name="replicas">The number of voters in the tested data group.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    [Arguments(3)]
    [Arguments(5)]
    [Timeout(120_000)]
    public async Task LivePartitionsFenceBothProtocols(int replicas, CancellationToken token)
    {
        var ports = new HeldPort[replicas * 2];
        try
        {
            for (var index = 0; index < ports.Length; index++)
                ports[index] = ListenPortPool.IntegrationTests.HoldPort();

            var nodes = new ClusterNode[replicas];
            var resp = new Uri[replicas];
            for (var i = 0; i < replicas; i++)
            {
                nodes[i] = new ClusterNode($"n{i.ToString(CultureInfo.InvariantCulture)}", ports[i].HttpUri);
                resp[i] = new UriBuilder(ports[replicas + i].HttpUri) { Scheme = "rediss" }.Uri;
                ports[replicas + i].Dispose();
            }

            using var directory = new TempDirectory("dynamic-quorum-partition");
            await using var fabric = new PartitionFabric();
            var ballots = new PartitionBallots();
            var rounds = new ElectionRoundCounter { BeginBallot = ballots.Begin };
            await using var cluster = TestCluster<ClusterStartOptions>.CreateDynamic(nodes, resp);
            _ = await cluster.StartAllAsync(
                node => new ClusterStartOptions
                {
                    ReplicaCount = replicas,
                    AutomaticFailoverEnabled = true,
                    QuorumReadsEnabled = true,
                    PartitionFabric = fabric,
                    ServicesConfigure = rounds.Register,
                    DataDir = Path.Join(directory, node),
                },
                cancellationToken: token);
            var map = await DynamicTopologyProbe.ReadInitialMapAsync(nodes[0].Uri, replicas, token);
            await ExerciseAsync(cluster, (nodes, resp, map.Companion(Present)), fabric, ballots, token);
        }
        finally
        {
            foreach (var port in ports)
                port?.Return();
        }
    }

    private static void AssertRespRefusal(string? error)
    {
        if (error == null || (!error.StartsWith("-TRYAGAIN ", StringComparison.Ordinal) && !error.StartsWith("-CLUSTERDOWN ", StringComparison.Ordinal)))
            throw new InvalidOperationException($"The isolated RESP node returned {error ?? "<miss>"}.");
    }

    private static async Task ExerciseAsync(
        TestCluster<ClusterStartOptions> cluster,
        (ClusterNode[] Nodes, Uri[] Resp, string Absent) endpoints,
        PartitionFabric fabric,
        PartitionBallots ballots,
        CancellationToken token)
    {
        var nodes = endpoints.Nodes;
        var (group, epoch, _) = await DynamicTopologyProbe.ReadOwnershipAsync(nodes[0].Uri, Present, 1, token);
        var before = await LocateAsync(endpoints, (nodes[0].Uri, group, epoch), null, token);
        await VerifyWritableAsync(before, "before", token);
        var ingress = endpoints.Resp[nodes[0].Uri == before.Native ? 1 : 0];
        await VerifyForwardingAsync(ingress, endpoints.Absent, token);

        await fabric.IsolateAsync(before.NodeId);
        var live = string.Equals(nodes[0].NodeId, before.NodeId, StringComparison.Ordinal) ? nodes[1].Uri : nodes[0].Uri;
        var elected = await LocateAsync(endpoints, (live, group, epoch), before.Native, token);
        _ = await Assert.That(elected.Hint.Term).IsGreaterThan(before.Hint.Term);
        await VerifyReadsAsync(elected, "before", token);
        await VerifyWritableAsync(elected, "majority", token);
        await VerifyUnavailableAsync(before.Native, before.Resp, before, token);
        _ = await DynamicMinorityNativeProbe.VerifyIsolatedAsync(before.Native, null, Cache, Present, token);

        var recovered = await HealAndVerifyAsync("leader isolation");
        foreach (var node in nodes)
            await fabric.IsolateAsync(node.NodeId);

        await (Cluster: cluster, Nodes: nodes, Group: group).WaitUntilAsync(
            static state =>
            {
                foreach (var node in state.Nodes)
                {
                    var leaders = state.Cluster[node.NodeId].Services.Require<IGroupLeaderTable>();
                    if (leaders.HasLocalAuthority(state.Group, out _))
                        return false;
                }

                return true;
            },
            token);
        for (var index = 0; index < nodes.Length; index++)
            await VerifyUnavailableAsync(nodes[index].Uri, endpoints.Resp[index], recovered, token);

        _ = await HealAndVerifyAsync("full partition");
        return;

        async Task<LeaderEndpoints> HealAndVerifyAsync(string phase)
        {
            ballots.MarkHeal();
            fabric.HealAll();
            try
            {
                return await VerifyRecoveredAsync(endpoints, (live, group, epoch), token);
            }
            catch (Exception error) when (error is TimeoutException or OperationCanceledException && !token.IsCancellationRequested)
            {
                var calls = ballots.Describe(group, CatalogLogCommand.GroupId);
                var hosts = Array.ConvertAll(nodes, node => (cluster[node.NodeId].Services, node.Uri));
                var summaries = await Task.WhenAll(
                    CatalogElectionDiagnostics.DescribeServicesAsync(hosts, group, token),
                    CatalogElectionDiagnostics.DescribeServicesAsync(hosts, CatalogLogCommand.GroupId, token));
                throw new TimeoutException(
                    $"Recovery after {phase} failed. Seed={live} epoch={epoch} {calls}{Environment.NewLine}{fabric.DescribeLinks()} {string.Join(Environment.NewLine, summaries)}",
                    error);
            }
        }
    }

    private static async Task ExpectNativeRefusalAsync(Task attempt, CancellationToken token)
    {
        var error = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(attempt, TimeSpan.FromSeconds(12), TimeProvider.System, token);
        _ = await Assert.That(PublicBinaryChannel.IsExplicitRefusal(error)).IsTrue().Because(error.Message);
    }

    private static async Task<LeaderEndpoints> LocateAsync(
        (ClusterNode[] Nodes, Uri[] Resp, string Absent) endpoints,
        (Uri Seed, string Group, ulong Epoch) route,
        Uri? previous,
        CancellationToken token)
    {
        using var deadline = new TimedCancellation(TimeSpan.FromSeconds(30), TimeProvider.System, token);
        while (true)
        {
            var (endpoint, term) = await DynamicTopologyProbe.FindLeaderAsync(route.Seed, Present, route.Epoch, previous, deadline.Token);
            var i = 0;
            while (i < endpoints.Nodes.Length && endpoints.Nodes[i].Uri != endpoint)
                i++;
            if (i == endpoints.Nodes.Length)
                throw new InvalidOperationException("The serving endpoint is not in the partition fabric.");

            using var channel = CreateBinaryChannel(endpoint);
            var client = new CacheWireClient(channel);
            var placement = (route.Group, route.Epoch);
            var present = await DynamicTopologyProbe.ReadLeaderHintAsync(client, endpoint, placement, Present, deadline.Token);
            var absent = await DynamicTopologyProbe.ReadLeaderHintAsync(client, endpoint, placement, endpoints.Absent, deadline.Token);
            if (present is not { Range: { } hitRange } hit || absent is not { Range: { } missRange } miss || hit.Term != term || miss.Term != term)
            {
                // The observer and the elected voter may publish leadership at different times.
                await Task.Delay(TimeSpan.FromMilliseconds(100), TimeProvider.System, deadline.Token);
                continue;
            }

            return hitRange.RangeId != missRange.RangeId || hitRange.Hash == missRange.Hash
                ? throw new InvalidOperationException("Both probes must identify distinct keys in the same serving range and term.")
                : new LeaderEndpoints(endpoints.Nodes[i].NodeId, endpoint, endpoints.Resp[i], hit, endpoints.Absent, miss);
        }
    }

    private static SetEntryAsyncRequest PrepareWrite(string key, string value) => new()
    {
        CacheName = Cache,
        Key = key,
        OperationId = RpcOperationIdentity.New(),
        Entry = new CacheEntryWire { Value = new CacheValue { StringValue = value } },
    };

    private static GetValueAsyncRequest ReadRequest(string key) => new() { CacheName = Cache, Key = key };

    private static Task<T> SendNativeAsync<T>(
        PublicBinaryChannel channel,
        in ClusterDirectHint hint,
        BinaryOperation operation,
        WireMessage request,
        WireParser<T> response,
        CancellationToken token)
        where T : WireMessage => channel.ExchangeAsync(
        BinaryOperation.ClusterCall,
        new ClusterDirectCall { Operation = operation, Hint = hint, PayloadMessage = request },
        response,
        null,
        token);

    private static async Task VerifyForwardingAsync(Uri ingress, string absent, CancellationToken token)
    {
        await using var forwarded = await RespSocketProbe.ConnectAsync(ingress, token);
        await forwarded.WaitUntilValueAsync(
            static async (client, stopping) =>
            {
                var value = await client.SendAsync(stopping, "GET", Present);
                if (value?.StartsWith("-TRYAGAIN ", StringComparison.Ordinal) == true)
                    return false;
                _ = await Assert.That(value).IsEqualTo("before-resp");
                return true;
            },
            token);
        _ = await Assert.That(await forwarded.SendAsync(token, "GET", absent)).IsEqualTo("$-1");
    }

    private static async Task VerifyReadsAsync(LeaderEndpoints actor, string value, CancellationToken token)
    {
        using var channel = CreateBinaryChannel(actor.Native);
        var read = await SendNativeAsync(channel, actor.Hint, BinaryOperation.GetValue, ReadRequest(Present), GetValueAsyncResponse.Parser, token);
        _ = await Assert.That((read.Found, read.Value?.StringValue)).IsEqualTo((true, value + "-native"));
        var empty = await SendNativeAsync(channel, actor.AbsentHint, BinaryOperation.GetValue, ReadRequest(actor.Absent), GetValueAsyncResponse.Parser, token);
        _ = await Assert.That(empty.Found).IsFalse();

        await using var resp = await RespSocketProbe.ConnectAsync(actor.Resp, token);
        _ = await Assert.That(await resp.SendAsync(token, "GET", Present)).IsEqualTo(value + "-resp");
        _ = await Assert.That(await resp.SendAsync(token, "GET", actor.Absent)).IsEqualTo("$-1");
    }

    private static async Task<LeaderEndpoints> VerifyRecoveredAsync(
        (ClusterNode[] Nodes, Uri[] Resp, string Absent) endpoints,
        (Uri Seed, string Group, ulong Epoch) route,
        CancellationToken token)
    {
        LeaderEndpoints? verified = null;
        await (Endpoints: endpoints, Route: route).WaitUntilValueAsync(
            async (state, stopping) =>
            {
                var actor = await LocateAsync(state.Endpoints, state.Route, null, stopping);
                try
                {
                    await VerifyReadsAsync(actor, "majority", stopping);
                    verified = actor;
                    return true;
                }
                catch (ServerCallException error) when (error.StatusCode == FrameStatus.Unavailable &&
                                                        (string.Equals(error.Message, ClusterNativeRedirect.RouteUnavailable, StringComparison.Ordinal) || string.Equals(
                                                            error.Message,
                                                            ServerOpContract.ReadQuorumUnconfirmedDetail,
                                                            StringComparison.Ordinal)))
                {
                    return false;
                }
            },
            TimeSpan.FromSeconds(35),
            token);
        return verified!;
    }

    private static async Task VerifyUnavailableAsync(Uri native, Uri resp, LeaderEndpoints verified, CancellationToken token)
    {
        using var channel = CreateBinaryChannel(native);
        await using var redis = await RespSocketProbe.ConnectAsync(resp, token);
        var get = new[] { "GET", Present };
        var set = new[] { "SET", Present, "refused" };

        // Reuse exactly the stamps that served a hit and a miss before the partition.
        foreach (var (key, hint) in new[] { (Present, verified.Hint), (verified.Absent, verified.AbsentHint) })
        {
            await ExpectNativeRefusalAsync(SendNativeAsync(channel, in hint, BinaryOperation.GetValue, ReadRequest(key), GetValueAsyncResponse.Parser, token), token);
            await ExpectNativeRefusalAsync(SendNativeAsync(channel, in hint, BinaryOperation.SetEntry, PrepareWrite(key, "refused"), SetAsyncResponse.Parser, token), token);
            get[1] = key;
            set[1] = key;
            AssertRespRefusal(await redis.SendAsync(token, get));
            AssertRespRefusal(await redis.SendAsync(token, set));
        }
    }

    private static async Task VerifyWritableAsync(LeaderEndpoints actor, string value, CancellationToken token)
    {
        using var channel = CreateBinaryChannel(actor.Native);
        var request = PrepareWrite(Present, value + "-native");
        await (Channel: channel, actor.Hint, Request: request).WaitUntilValueAsync(
            static async (call, stopping) =>
            {
                try
                {
                    _ = await SendNativeAsync(call.Channel, in call.Hint, BinaryOperation.SetEntry, call.Request, SetAsyncResponse.Parser, stopping);
                    return true;
                }
                catch (ServerCallException error) when (error.StatusCode is FrameStatus.Unavailable or FrameStatus.FailedPrecondition)
                {
                    return false;
                }
            },
            token);
        await using var resp = await RespSocketProbe.ConnectAsync(actor.Resp, token);
        _ = await Assert.That(await resp.SendAsync(token, "SET", Present, value + "-resp")).IsEqualTo("+OK");
        await VerifyReadsAsync(actor, value, token);
    }

    private sealed record LeaderEndpoints(string NodeId, Uri Native, Uri Resp, ClusterDirectHint Hint, string Absent, ClusterDirectHint AbsentHint);
}
