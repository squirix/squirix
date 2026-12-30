extern alias Sdk;

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Text;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Sdk::Squirix.Client;
using Squirix.Server.TestKit.Mtls;
using Squirix.Server.TestKit.Networking;
using Squirix.Testing.ClusterHosting.Fixtures;
using Squirix.Testing.ClusterHosting.Fixtures.ProcessHosting;
using StackExchange.Redis;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using CacheSdk = Sdk::Squirix;

namespace Squirix.Testing.ClusterHosting.Cluster;

/// <summary>Measures one moving and one stationary key through a real Redis client's recovery.</summary>
internal static class DynamicRespHandoff
{
    private const int Pairs = 32;
    private static readonly string Moving = RangeProcessKeys.Moving("resp-moving");
    private static readonly string Stationary = RangeProcessKeys.Retained("resp-stationary");

    internal static Task<ConnectionMultiplexer> ConnectAsync(DynamicProcessNode node, bool allowAdmin, CancellationToken token)
    {
        var options = new ConfigurationOptions
        {
            AbortOnConnectFail = true,
            AllowAdmin = allowAdmin,
            Ssl = true,
            SslHost = "localhost",
            Protocol = RedisProtocol.Resp3,
        };
        options.EndPoints.Add(node.RespUri.Host, node.RespUri.Port);

        if (DynamicProcessTls.CreateClientOptions().RemoteCertificateValidationCallback is { } validate)
            options.CertificateValidation += validate;

        return ConnectionMultiplexer.ConnectAsync(options).WaitAsync(token);
    }

    internal static async Task<(RedisValue Value, long ObservedAt)> ReadWhenAvailableAsync(IDatabase cache, string key, CancellationToken token)
    {
        using var wait = CancellationTokenSource.CreateLinkedTokenSource(token);
        wait.CancelAfter(TimeSpan.FromSeconds(30));
        while (true)
        {
            try
            {
                var read = await cache.StringGetAsync(key).WaitAsync(wait.Token);
                return (read, Stopwatch.GetTimestamp());
            }
            catch (Exception error) when (IsTransition(error))
            {
                await Task.Delay(TimeSpan.FromMilliseconds(100), TimeProvider.System, wait.Token);
            }
        }
    }

    internal static async Task RunAsync(
        string directory,
        Guid clusterId,
        DynamicProcessNode[] nodes,
        ServerProcess[] processes,
        DynamicProcessTiming timing,
        CancellationToken token)
    {
        timing.Begin("connect and warm");
        await using var redis = await ConnectAsync(nodes[0], false, token);
        var cache = redis.GetDatabase();
        await JoinObservation.WarmAsync(cache, "confirmed", token);
        var (sourceGroup, sourceEpoch, stationaryGroup, stationaryEpoch) = await ReadInitialAsync(nodes[0].Uri, token);
        timing.Begin("before join samples");
        var before = await MeasureAsync(nodes, processes, null, token);

        timing.Begin("native connect");
        var options = new SquirixClientOptions { Endpoints = { nodes[0].Uri } };
        await using var sdk = await SquirixClient.ConnectAsync(options, DynamicProcessTls.CreateClientOptions(), token);
        var native = await sdk.GetCacheAsync<string>("route-probes", token);
        before["groups"] = await GroupRoutes.VerifyGroupRoutesAsync((native, nodes), processes, null, (timing, "before join"), token);
        timing.Begin("prepare candidate");
        using var candidate = new DynamicProcessNode("resp-candidate", observeHandoff: true) { ObserveResp = true };
        await File.WriteAllBytesAsync(Path.Join(directory, candidate.NodeId + ".pfx"), SharedClusterCertificates.GetNodePfx(candidate.NodeId), token);
        var joinTraffic = await DynamicRouteMetrics.ReadRespTrafficAsync(processes, null, token);
        timing.Begin("join candidate");
        var joinAt = Stopwatch.GetTimestamp();
        var observing = JoinObservation.ObserveJoinAsync(cache, processes[0], sourceEpoch, token);
        await using var joined = await candidate.JoinAsync(directory, clusterId, nodes[^1], nodes.Length, token);
        await DynamicDeployment.RequestExpansionAsync(directory, clusterId, nodes, candidate, token);
        DynamicProcessNode[] expanded = [.. nodes, candidate];
        ServerProcess[] members = [.. processes, joined];
        timing.Begin("wait for ownership change");
        var ((targetGroup, targetEpoch, targetVoters), observedAt, during) = await JoinObservation.AwaitJoinAsync(observing, members);
        await VerifyPlacementAsync((targetGroup, targetEpoch, targetVoters), (sourceGroup, sourceEpoch), candidate);
        timing.Begin("validate cutover");
        var (retainedGroup, retainedEpoch, _) = await DynamicTopologyProbe.ReadOwnershipAsync(joined.Uri, Stationary, stationaryEpoch + 1, token);
        _ = await Assert.That((retainedGroup, retainedEpoch)).IsEqualTo((stationaryGroup, stationaryEpoch + 1));
        await JoinObservation.AddJoinTrafficAsync(during, members, joinTraffic, token);
        timing.Begin("after move samples");
        var cutover = await MeasureAsync(expanded, members, null, token);
        cutover["groups"] = await GroupRoutes.VerifyGroupRoutesAsync((native, expanded), members, null, (timing, "after move"), token);
        var (offline, recovery) = await RecoverAsync((cache, expanded), members, (joined.Uri, targetEpoch), timing, token);
        timing.Begin("after exit samples");
        var after = await MeasureAsync(expanded, members, offline, token);
        after["groups"] = await GroupRoutes.VerifyGroupRoutesAsync((native, expanded), members, offline, (timing, "after exit"), token);
        var result = new JsonObject
        {
            ["phases"] = timing.Snapshot(),
            ["replicas"] = nodes.Length,
            ["movingKey"] = Moving,
            ["stationaryKey"] = Stationary,
            ["sourceEpoch"] = sourceEpoch,
            ["targetEpoch"] = targetEpoch,
            ["joinToObservationMs"] = Stopwatch.GetElapsedTime(joinAt, observedAt).TotalMilliseconds,
            ["beforeJoin"] = before,
            ["joinObservation"] = during,
            ["afterMove"] = cutover,
            ["afterExit"] = after,
            ["recovery"] = recovery,
        };
        timing.Begin("save evidence and close clients");
        await SaveAsync(directory, nodes.Length, result, token);
    }

    private static async Task<long> ConfirmDirectRoutesAsync(
        (IDatabase Moving, IDatabase Stationary) clients,
        ServerProcess[] members,
        ServerProcess offline,
        CancellationToken token)
    {
        using var limit = CancellationTokenSource.CreateLinkedTokenSource(token);
        limit.CancelAfter(TimeSpan.FromSeconds(10));
        var previous = await DynamicRouteMetrics.ReadRespTrafficAsync(members, offline, limit.Token);
        var redirects = 0L;
        var consecutive = 0;
        while (consecutive < 2)
        {
            var (moving, _) = await ReadWhenAvailableAsync(clients.Moving, Moving, limit.Token);
            var (stationary, _) = await ReadWhenAvailableAsync(clients.Stationary, Stationary, limit.Token);
            _ = await Assert.That(moving).IsEqualTo((RedisValue)"confirmed");
            _ = await Assert.That(stationary).IsEqualTo((RedisValue)"confirmed");
            var current = await DynamicRouteMetrics.ReadRespTrafficAsync(members, offline, limit.Token);
            var delta = current.Since(in previous);
            _ = await Assert.That(delta.Forwards).IsEqualTo(0L);
            redirects += delta.Redirects;
            consecutive = delta == new DynamicRouteMetrics.RespTraffic(2, 0, 0, 0, 0) ? consecutive + 1 : 0;
            previous = current;
        }

        return redirects;
    }

    private static async Task ConfirmGetAsync(IDatabase cache, string key, string value, CancellationToken token) =>
        _ = await Assert.That(await cache.StringGetAsync(key).WaitAsync(token)).IsEqualTo((RedisValue)value);

    private static async Task ConfirmSetAsync(IDatabase cache, string key, string value, CancellationToken token) =>
        _ = await Assert.That(await cache.StringSetAsync(key, value).WaitAsync(token)).IsTrue();

    private static async Task<DynamicTopologyProbe.Diagnostics.Observation> CaptureRoutesAsync(Uri observer, CancellationToken token)
    {
        using var limit = CancellationTokenSource.CreateLinkedTokenSource(token);
        limit.CancelAfter(TimeSpan.FromSeconds(8));
        var routes = await DynamicTopologyProbe.Diagnostics.CaptureAsync(observer, limit.Token);
        token.ThrowIfCancellationRequested();
        return routes;
    }

    private static string DescribeRoutes(DynamicTopologyProbe.Diagnostics.Observation routes) =>
        $"Moving key:{Environment.NewLine}{routes.DescribeKey(Moving)}{Environment.NewLine}Stationary key:{Environment.NewLine}{routes.DescribeKey(Stationary)}";

    private static bool IsTransition(Exception error) =>
        error is RedisConnectionException or RedisTimeoutException || (error is RedisServerException refusal && RespCommandTiming.IsSlotRefusal(refusal));

    private static async Task<DynamicProcessNode> LeaderNodeAsync(DynamicProcessNode[] nodes, Uri observer, string key, CancellationToken token)
    {
        var (leader, _) = await DynamicTopologyProbe.FindLeaderAsync(observer, key, 1, null, token);
        return Array.Find(nodes, node => node.Uri == leader) ?? ThrowUnknownNode();
    }

    private static async Task<JsonObject> MeasureAsync(DynamicProcessNode[] nodes, ServerProcess[] members, ServerProcess? offline, CancellationToken token)
    {
        var observer = TestThrowHelper.Required(Array.Find(members, process => process != offline), "No topology observer survived.");
        await using var movingClient = await ConnectAsync(await LeaderNodeAsync(nodes, observer.Uri, Moving, token), false, token);
        await using var stationaryClient = await ConnectAsync(await LeaderNodeAsync(nodes, observer.Uri, Stationary, token), false, token);

        await GroupRoutes.WarmUpAsync(movingClient, stationaryClient, token);
        var routesBefore = await CaptureRoutesAsync(observer.Uri, token);
        var before = await DynamicRouteMetrics.ReadRespTrafficAsync(members, offline, token);
        var reads = new double[Pairs];
        var writes = new double[Pairs];
        var readRefusals = 0L;
        var writeRefusals = 0L;
        using var window = CancellationTokenSource.CreateLinkedTokenSource(token);
        window.CancelAfter(TimeSpan.FromSeconds(45));
        var start = Stopwatch.GetTimestamp();
        for (var i = 0; i < Pairs; i++)
        {
            var cache = ((i & 1) == 0 ? movingClient : stationaryClient).GetDatabase();
            var key = (i & 1) == 0 ? Moving : Stationary;
            var (write, refusedWrite) = await RespCommandTiming.MeasureCommandAsync(
                (Cache: cache, Key: key),
                static (state, ct) => ConfirmSetAsync(state.Cache, state.Key, "confirmed", ct),
                window.Token);
            var (read, refusedRead) = await RespCommandTiming.MeasureCommandAsync(
                (Cache: cache, Key: key),
                static (state, ct) => ConfirmGetAsync(state.Cache, state.Key, "confirmed", ct),
                window.Token);
            writes[i] = write;
            reads[i] = read;
            writeRefusals += refusedWrite;
            readRefusals += refusedRead;
        }

        var elapsed = Stopwatch.GetElapsedTime(start);
        var traffic = (await DynamicRouteMetrics.ReadRespTrafficAsync(members, offline, token)).Since(in before);
        var expected = new DynamicRouteMetrics.RespTraffic((2L * Pairs) + readRefusals + writeRefusals, 0, 0, 0, 0);
        await VerifyMeasuredTrafficAsync(observer.Uri, offline, routesBefore, traffic, expected, token);
        Array.Sort(reads);
        Array.Sort(writes);
        return new JsonObject
        {
            ["latencyScope"] = "successful-attempt",
            ["reads"] = Pairs,
            ["writes"] = Pairs,
            ["readRefusals"] = readRefusals,
            ["writeRefusals"] = writeRefusals,
            ["readsP50Ms"] = reads[(Pairs / 2) - 1],
            ["readsP95Ms"] = reads[^2],
            ["readsP99Ms"] = reads[^1],
            ["writesP50Ms"] = writes[(Pairs / 2) - 1],
            ["writesP95Ms"] = writes[^2],
            ["writesP99Ms"] = writes[^1],
            ["writesPerSecond"] = Pairs / elapsed.TotalSeconds,
            ["requests"] = traffic.Requests,
            ["redirects"] = traffic.Redirects,
            ["forwards"] = traffic.Forwards,
            ["askReplies"] = traffic.AskReplies,
            ["askingRequests"] = traffic.AskingRequests,
        };
    }

    private static async Task<(Uri Endpoint, ulong Term, long ObservedAt)> ObserveAuthorityAsync(Uri survivor, ulong epoch, Uri former, CancellationToken token)
    {
        var (endpoint, term) = await DynamicTopologyProbe.FindLeaderAsync(survivor, Moving, epoch, former, token);
        return (endpoint, term, Stopwatch.GetTimestamp());
    }

    private static async Task<(string SourceGroup, ulong SourceEpoch, string StationaryGroup, ulong StationaryEpoch)> ReadInitialAsync(Uri seed, CancellationToken token)
    {
        var (sourceGroup, sourceEpoch, _) = await DynamicTopologyProbe.ReadOwnershipAsync(seed, Moving, 1, token);
        var (stationaryGroup, stationaryEpoch, _) = await DynamicTopologyProbe.ReadOwnershipAsync(seed, Stationary, 1, token);
        return (sourceGroup, sourceEpoch, stationaryGroup, stationaryEpoch);
    }

    private static async Task<(ServerProcess Offline, JsonObject Evidence)> RecoverAsync(
        (IDatabase Cache, DynamicProcessNode[] Nodes) clients,
        ServerProcess[] members,
        (Uri Inspection, ulong Epoch) placement,
        DynamicProcessTiming timing,
        CancellationToken token)
    {
        var cache = clients.Cache;
        timing.Begin("locate leader");
        var (victim, term) = await DynamicTopologyProbe.FindLeaderAsync(placement.Inspection, Moving, placement.Epoch, null, token);
        var offline = Array.Find(members, process => process.Uri == victim) ?? ThrowUnknownLeader();
        timing.Begin("stop leader");
        var start = Stopwatch.GetTimestamp();
        await offline.StopAsync(token);
        timing.Begin("elect leader and recover reads");
        var survivor = members[0].Uri == victim ? members[1].Uri : members[0].Uri;
        var reading = ReadWhenAvailableAsync(cache, Moving, token);
        var observing = ObserveAuthorityAsync(survivor, placement.Epoch, victim, token);
        await Task.WhenAll(reading, observing);
        var (confirmed, firstReadAt) = await reading;
        var (replacement, newTerm, authorityObservedAt) = await observing;
        var (stationary, _) = await ReadWhenAvailableAsync(cache, Stationary, token);
        _ = await Assert.That(confirmed).IsEqualTo((RedisValue)"confirmed");
        _ = await Assert.That(stationary).IsEqualTo((RedisValue)"confirmed");
        _ = await Assert.That(newTerm).IsGreaterThan(term);
        timing.Begin("restore direct routes");
        await using var movingClient = await ConnectAsync(await LeaderNodeAsync(clients.Nodes, survivor, Moving, token), false, token);
        await using var stationaryClient = await ConnectAsync(await LeaderNodeAsync(clients.Nodes, survivor, Stationary, token), false, token);
        var redirects = await ConfirmDirectRoutesAsync((movingClient.GetDatabase(), stationaryClient.GetDatabase()), members, offline, token);
        return (offline, new JsonObject
        {
            ["directRoutesMs"] = Stopwatch.GetElapsedTime(start).TotalMilliseconds,
            ["convergenceRedirects"] = redirects,
            ["victim"] = victim.AbsoluteUri,
            ["victimTerm"] = term,
            ["replacement"] = replacement.AbsoluteUri,
            ["replacementTerm"] = newTerm,
            ["authorityObservedMs"] = Stopwatch.GetElapsedTime(start, authorityObservedAt).TotalMilliseconds,
            ["firstSuccessfulReadMs"] = Stopwatch.GetElapsedTime(start, firstReadAt).TotalMilliseconds,
        });
    }

    private static Task SaveAsync(string directory, int replicas, JsonObject evidence, CancellationToken token)
    {
        var results = Environment.GetEnvironmentVariable("SQUIRIX_DYNAMIC_TEST_RESULTS") ?? directory;
        _ = Directory.CreateDirectory(results);
        var path = Path.Join(results, replicas.ToString(CultureInfo.InvariantCulture) + "-replicas-resp-handoff.json");
        return File.WriteAllTextAsync(path, evidence.ToJsonString(), token);
    }

    private static ServerProcess ThrowUnknownLeader() => throw new InvalidOperationException("The moved range leader was not provisioned.");

    private static DynamicProcessNode ThrowUnknownNode() => throw new InvalidOperationException("The range leader is outside the deployment.");

    private static async Task VerifyMeasuredTrafficAsync(
        Uri observer,
        ServerProcess? offline,
        DynamicTopologyProbe.Diagnostics.Observation routesBefore,
        DynamicRouteMetrics.RespTraffic traffic,
        DynamicRouteMetrics.RespTraffic expected,
        CancellationToken token)
    {
        if (traffic != expected)
        {
            var routesAfter = await CaptureRoutesAsync(observer, token);
            var phase = offline == null ? "after cutover" : $"after stopping {offline.Uri}";
            await TestContext.GetRequiredCurrent().OutputWriter.WriteLineAsync(
                $"RESP traffic {phase}. Observer {observer}. Expected {expected}, observed {traffic}.{Environment.NewLine}Before:{Environment.NewLine}{DescribeRoutes(routesBefore)}{Environment.NewLine}After:{Environment.NewLine}{DescribeRoutes(routesAfter)}"
                   .AsMemory(),
                token);
        }

        _ = await Assert.That(traffic).IsEqualTo(expected);
    }

    private static async Task VerifyPlacementAsync(
        (string TargetGroup, ulong TargetEpoch, string[] TargetVoters) placement,
        (string SourceGroup, ulong SourceEpoch) original,
        DynamicProcessNode candidate)
    {
        var (targetGroup, targetEpoch, targetVoters) = placement;
        var (sourceGroup, sourceEpoch) = original;
        _ = await Assert.That(targetEpoch).IsEqualTo(sourceEpoch + 2);
        _ = await Assert.That(targetGroup).IsNotEqualTo(sourceGroup);
        _ = await Assert.That(Array.IndexOf(targetVoters, candidate.NodeId)).IsGreaterThanOrEqualTo(0);
    }

    private static class GroupRoutes
    {
        private static readonly TimeSpan NativeRouteTimeout = TimeSpan.FromSeconds(20);

        internal static async Task<JsonArray> VerifyGroupRoutesAsync(
            (CacheSdk.ICache<string> Native, DynamicProcessNode[] Nodes) clients,
            ServerProcess[] members,
            ServerProcess? offline,
            (DynamicProcessTiming Timing, string Phase) stage,
            CancellationToken token)
        {
            try
            {
                return await MeasureGroupRoutesAsync(clients, members, offline, stage, token);
            }
            catch (RedisServerException error) when (error.Message.StartsWith("TRYAGAIN", StringComparison.Ordinal))
            {
                foreach (var node in clients.Nodes)
                    TestContext.GetRequiredCurrent().Output.WriteLine($"RESP {stage.Phase} node={node.NodeId} native={node.Uri} resp={node.RespUri} offline={node.Uri == offline?.Uri}");

                Array.ForEach(members, static member => _ = member.CaptureFailure());
                throw;
            }
        }

        internal static async Task WarmUpAsync(ConnectionMultiplexer movingClient, ConnectionMultiplexer stationaryClient, CancellationToken token)
        {
            // Keep discovery and connection establishment outside the direct samples.
            var (moving, _) = await ReadWhenAvailableAsync(movingClient.GetDatabase(), Moving, token);
            var (stationary, _) = await ReadWhenAvailableAsync(stationaryClient.GetDatabase(), Stationary, token);
            _ = await Assert.That(moving).IsEqualTo((RedisValue)"confirmed");
            _ = await Assert.That(stationary).IsEqualTo((RedisValue)"confirmed");
        }

        private static async Task<JsonArray> MeasureGroupRoutesAsync(
            (CacheSdk.ICache<string> Native, DynamicProcessNode[] Nodes) clients,
            ServerProcess[] members,
            ServerProcess? offline,
            (DynamicProcessTiming Timing, string Phase) stage,
            CancellationToken token)
        {
            var seed = ReferenceEquals(members[0], offline) ? members[1] : members[0];
            stage.Timing.Begin($"{stage.Phase} discover routes");
            var keys = await DynamicTopologyProbe.ReadGroupKeysAsync(seed.Uri, members.Length, token);
            var evidence = new JsonArray();

            // Share connections only within this topology phase. Keep requests serial for the cluster-wide counters.
            await using var connections = new PhaseConnections();
            foreach (var (group, key) in keys)
            {
                stage.Timing.Begin($"{stage.Phase} group {group} Native");
                var target = await LeaderNodeAsync(clients.Nodes, seed.Uri, key, token);
                var directClient = await connections.GetAsync(target, token);
                var resp = directClient.GetDatabase();
                var value = Guid.NewGuid().ToString("N");
                await WaitForNativeRouteAsync(clients.Native, key, token);
                var convergence = new JsonArray();
                if (offline == null)
                    _ = await ReadWhenAvailableAsync(resp, key, token);

                var (nativeRequests, nativeForwards) = await VerifyNativeAsync(clients.Native, members, offline, key, value, token);

                stage.Timing.Begin($"{stage.Phase} group {group} RESP write route");
                var before = offline == null
                    ? await DynamicRouteMetrics.ReadRespTrafficAsync(members, offline, token)
                    : await RouteConvergence.WaitAsync(resp, members, offline, (key, null), convergence, token);
                await ConfirmSetAsync(resp, key, value, token);
                var set = await DynamicRouteMetrics.ReadRespTrafficAsync(members, offline, token);
                var direct = new DynamicRouteMetrics.RespTraffic(1, 0, 0, 0, 0);
                var writeTraffic = set.Since(in before);
                _ = await Assert.That(writeTraffic).IsEqualTo(direct);

                // A successful SET can precede RESP route convergence after either handoff or election.
                stage.Timing.Begin($"{stage.Phase} group {group} RESP read route");
                var ready = await RouteConvergence.WaitAsync(resp, members, offline, (key, value), convergence, token, set);
                await ConfirmGetAsync(resp, key, value, token);
                var readTraffic = (await DynamicRouteMetrics.ReadRespTrafficAsync(members, offline, token)).Since(in ready);
                _ = await Assert.That(readTraffic).IsEqualTo(direct);
                var other = OtherNode(clients.Nodes, target, offline);
                var ingress = await connections.GetAsync(other, token);
                stage.Timing.Begin($"{stage.Phase} group {group} RESP forwarding ingress={other.NodeId} expected={target.NodeId}");
                var (readForwards, writeForwards) = await VerifyForwardingAsync((ingress, resp), members, offline, key, value, token);
                JsonNode observation = new JsonObject
                {
                    ["group"] = group,
                    ["key"] = key,
                    ["wrongIngressReadForwards"] = readForwards,
                    ["wrongIngressWriteForwards"] = writeForwards,
                    ["nativeRequests"] = nativeRequests,
                    ["respRequests"] = writeTraffic.Requests + readTraffic.Requests,
                    ["forwards"] = writeTraffic.Forwards + readTraffic.Forwards + nativeForwards,
                    ["redirects"] = writeTraffic.Redirects + readTraffic.Redirects,
                    ["convergence"] = convergence,
                };
                evidence.Add(observation);
            }

            return evidence;
        }

        private static DynamicProcessNode OtherNode(DynamicProcessNode[] nodes, DynamicProcessNode target, ServerProcess? offline) =>
            Array.Find(nodes, n => n != target && n.Uri != offline?.Uri)!;

        private static async Task<(long Reads, long Writes)> VerifyForwardingAsync(
            (ConnectionMultiplexer Ingress, IDatabase Direct) clients,
            ServerProcess[] members,
            ServerProcess? offline,
            string key,
            string value,
            CancellationToken token)
        {
            var (ingress, resp) = clients;
            var ingressBefore = await DynamicRouteMetrics.ReadRespTrafficAsync(members, offline, token);
            await ConfirmGetAsync(ingress.GetDatabase(), key, value, token);
            var afterGet = await DynamicRouteMetrics.ReadRespTrafficAsync(members, offline, token);
            var forwarded = afterGet.Since(in ingressBefore);
            _ = await Assert.That(forwarded).IsEqualTo(new DynamicRouteMetrics.RespTraffic(1, 0, 1, 0, 0));
            var forwardedValue = Guid.NewGuid().ToString("N");
            await ConfirmSetAsync(ingress.GetDatabase(), key, forwardedValue, token);
            var forwardedSet = (await DynamicRouteMetrics.ReadRespTrafficAsync(members, offline, token)).Since(in afterGet);
            _ = await Assert.That(forwardedSet).IsEqualTo(new DynamicRouteMetrics.RespTraffic(1, 0, 1, 0, 0));
            await ConfirmGetAsync(resp, key, forwardedValue, token);
            return (forwarded.Forwards, forwardedSet.Forwards);
        }

        private static async Task<(long Requests, long Forwards)> VerifyNativeAsync(
            CacheSdk.ICache<string> native,
            ServerProcess[] members,
            ServerProcess? offline,
            string key,
            string value,
            CancellationToken token)
        {
            using var probe = new Activity("native-route-probe");
            using var listener = NativeRouteTrace.Listen(probe);
            var before = await DynamicRouteMetrics.ReadNativeAsync(members, offline, token);
            probe.DisplayName = "SET";
            await native.SetAsync(key, value, cancellationToken: token);
            var written = await DynamicRouteMetrics.ReadNativeAsync(members, offline, token);
            var writes = written.Since(in before);
            await VerifyNativeSampleAsync("SET", writes, members);
            probe.DisplayName = "GET";
            var read = await native.GetValueAsync(key, token);
            _ = await Assert.That((read.Found, read.Value)).IsEqualTo((true, value));
            var served = await DynamicRouteMetrics.ReadNativeAsync(members, offline, token);
            var reads = served.Since(in written);
            await VerifyNativeSampleAsync("GET", reads, members);
            return (served.Direct - before.Direct, served.Forwards - before.Forwards);
        }

        private static async Task VerifyNativeSampleAsync(string operation, DynamicRouteMetrics.NativeTraffic sample, ServerProcess[] members)
        {
            if (sample != new DynamicRouteMetrics.NativeTraffic(1, 0, 1, 0))
            {
                TestContext.GetRequiredCurrent().Output.WriteLine($"native {operation} {sample}");
                Array.ForEach(members, static member => _ = member.CaptureFailure());
            }

            _ = await Assert.That((sample.Direct, sample.Forwards)).IsEqualTo((1L, 0L));
            _ = await Assert.That((sample.Succeeded, sample.Refused)).IsEqualTo((1L, 0L));
        }

        private static async Task WaitForNativeRouteAsync(CacheSdk.ICache<string> native, string key, CancellationToken token)
        {
            _ = await Eventually.SucceedsAsync(
                (Native: native, Key: key),
                static (state, stopping) => state.Native.GetValueAsync(state.Key, stopping),
                NativeRouteTimeout,
                [],
                token);
        }

        private sealed class PhaseConnections : IAsyncDisposable
        {
            private readonly Dictionary<DynamicProcessNode, ConnectionMultiplexer> _clients = [];

            public async ValueTask DisposeAsync()
            {
                foreach (var client in _clients.Values)
                    await client.DisposeAsync();
            }

            internal async ValueTask<ConnectionMultiplexer> GetAsync(DynamicProcessNode node, CancellationToken token)
            {
                if (!_clients.TryGetValue(node, out var client))
                {
                    client = await ConnectAsync(node, false, token);
                    _clients.Add(node, client);
                }

                return client;
            }
        }
    }

    private static class JoinObservation
    {
        internal static async Task AddJoinTrafficAsync(JsonObject samples, ServerProcess[] members, DynamicRouteMetrics.RespTraffic before, CancellationToken token)
        {
            var traffic = (await DynamicRouteMetrics.ReadRespTrafficAsync(members, null, token)).Since(in before);
            samples["requests"] = traffic.Requests;
            samples["redirects"] = traffic.Redirects;
            samples["forwards"] = traffic.Forwards;
            samples["askReplies"] = traffic.AskReplies;
            samples["askingRequests"] = traffic.AskingRequests;
            var attempts = samples["observedAttempts"]!.GetValue<long>();
            _ = await Assert.That(attempts).IsGreaterThan(0L);
            _ = await Assert.That(traffic.Requests).IsGreaterThanOrEqualTo(attempts);
            _ = await Assert.That(traffic.Forwards).IsLessThanOrEqualTo(traffic.Requests);
            _ = await Assert.That((traffic.Redirects, traffic.AskReplies, traffic.AskingRequests)).IsEqualTo((0L, 0L, 0L));
        }

        internal static async Task<T> AwaitJoinAsync<T>(Task<T> observation, ServerProcess[] members)
        {
            try
            {
                return await observation;
            }
            catch (Exception error) when (error is OperationCanceledException or TimeoutException)
            {
                Array.ForEach(members, static member => _ = member.CaptureFailure());
                throw;
            }
            catch (RedisServerException error) when (string.Equals(error.Message, "ERR commit outcome unknown", StringComparison.Ordinal) ||
                                                     string.Equals(error.Message, "ERR cache operation unavailable", StringComparison.Ordinal))
            {
                // Capture the server-side cause without retrying the failed operation.
                var marker = string.Equals(error.Message, "ERR commit outcome unknown", StringComparison.Ordinal)
                    ? "Replica commit outcome is unknown"
                    : "RESP cache operation unavailable";
                var details = new StringBuilder(error.Message);
                using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
                foreach (var member in members)
                {
                    try
                    {
                        await member.StopAsync(timeout.Token);
                        var output = await member.ReadOutputAsync().WaitAsync(timeout.Token);
                        var offset = output.LastIndexOf(marker, StringComparison.Ordinal);
                        if (offset >= 0)
                            _ = details.AppendLine().Append(member.Uri).Append(' ').Append(output, offset, Math.Min(3000, output.Length - offset));
                    }
                    catch (Exception failure) when (failure is OperationCanceledException or InvalidOperationException)
                    {
                        _ = details.AppendLine().Append(member.Uri).Append(' ').Append(failure.Message);
                    }
                }

                throw new InvalidOperationException(details.ToString(), error);
            }
        }

        internal static async Task<(int Read, int Write)> MeasureMovingAsync(IDatabase cache, List<double> reads, List<double> writes, CancellationToken token)
        {
            var writing = false;
            try
            {
                var read = Stopwatch.GetTimestamp();
                _ = await Assert.That(await cache.StringGetAsync(Moving).WaitAsync(token)).IsEqualTo((RedisValue)"confirmed");
                reads.Add(Stopwatch.GetElapsedTime(read).TotalMilliseconds);
                writing = true;
                var write = Stopwatch.GetTimestamp();
                _ = await Assert.That(await cache.StringSetAsync(Moving, "confirmed").WaitAsync(token)).IsTrue();
                writes.Add(Stopwatch.GetElapsedTime(write).TotalMilliseconds);
            }
            catch (RedisServerException refusal) when (RespCommandTiming.IsSlotRefusal(refusal))
            {
                return writing ? (0, 1) : (1, 0);
            }

            return (0, 0);
        }

        internal static async Task<((string GroupId, ulong Epoch, string[] Voters) Placement, long ObservedAt, JsonObject Samples)> ObserveJoinAsync(
            IDatabase cache,
            ServerProcess inspection,
            ulong epoch,
            CancellationToken token)
        {
            var pace = ReadJoinPace();
            var placement = DynamicTopologyProbe.ReadOwnershipAsync(inspection.Uri, Moving, epoch + 2, token, TestContext.GetRequiredCurrent().Output.WriteLine);
            var reads = new List<double>();
            var writes = new List<double>();
            var stationaryPairs = 0;
            var stationaryRefusals = 0;
            var readRefusals = 0;
            var writeRefusals = 0;
            var start = Stopwatch.GetTimestamp();
            do
            {
                var (_, refusedSet) = await RespCommandTiming.MeasureCommandAsync(cache, static (client, ct) => ConfirmSetAsync(client, Stationary, "confirmed", ct), token);
                var (_, refusedGet) = await RespCommandTiming.MeasureCommandAsync(cache, static (client, ct) => ConfirmGetAsync(client, Stationary, "confirmed", ct), token);
                stationaryRefusals += refusedSet + refusedGet;
                stationaryPairs++;
                var (readRejected, writeRejected) = await MeasureMovingAsync(cache, reads, writes, token);
                readRefusals += readRejected;
                writeRefusals += writeRejected;

                await Task.Delay(pace, TimeProvider.System, token);
            }
            while (!placement.IsCompleted);

            if (placement.IsCanceled && !token.IsCancellationRequested)
                await ReportStalledPlacementAsync(inspection, (reads.Count, writes.Count, stationaryPairs), token);

            var moved = await placement;
            var observedAt = Stopwatch.GetTimestamp();
            _ = await Assert.That(reads.Count).IsGreaterThan(0);
            _ = await Assert.That(writes.Count).IsGreaterThan(0);
            reads.Sort();
            writes.Sort();
            var samples = new JsonObject
            {
                ["paceMs"] = pace.TotalMilliseconds,
                ["movingReads"] = reads.Count,
                ["movingWrites"] = writes.Count,
                ["movingRetries"] = readRefusals + writeRefusals,
                ["movingReadRefusals"] = readRefusals,
                ["movingWriteRefusals"] = writeRefusals,
                ["latencyScope"] = "successful-attempt",
                ["movingReadsP99Ms"] = reads[(((reads.Count * 99) + 99) / 100) - 1],
                ["movingWritesP99Ms"] = writes[(((writes.Count * 99) + 99) / 100) - 1],
                ["movingWritesPerSecond"] = writes.Count / Stopwatch.GetElapsedTime(start, observedAt).TotalSeconds,
                ["stationaryRefusals"] = stationaryRefusals,
                ["stationaryReads"] = stationaryPairs,
                ["stationaryWrites"] = stationaryPairs,
                ["observedAttempts"] = (2L * stationaryPairs) + stationaryRefusals + reads.Count + writes.Count + readRefusals + writeRefusals,
            };
            return (moved, observedAt, samples);
        }

        internal static TimeSpan ReadJoinPace()
        {
            var pace = int.Parse(Environment.GetEnvironmentVariable("SQUIRIX_RESP_JOIN_PACE_MS") ?? "100", CultureInfo.InvariantCulture);
            return pace >= 0 ? TimeSpan.FromMilliseconds(pace) : throw new InvalidDataException("The join pace must be nonnegative.");
        }

        internal static async Task ReportStalledPlacementAsync(ServerProcess inspection, (int MovingReads, int MovingWrites, int StationaryPairs) work, CancellationToken token)
        {
            var layout = await DynamicTopologyProbe.DescribeAsync(inspection.Uri, Moving, token);
            var workSummary = string.Create(CultureInfo.InvariantCulture, $"Moving GET={work.MovingReads}, SET={work.MovingWrites}, stationary pairs={work.StationaryPairs}.");
            await TestContext.GetRequiredCurrent().OutputWriter.WriteLineAsync(workSummary.AsMemory(), token);
            await TestContext.GetRequiredCurrent().OutputWriter.WriteLineAsync(layout.AsMemory(), token);
        }

        internal static async Task WarmAsync(IDatabase cache, string value, CancellationToken token)
        {
            await WarmKeyAsync(cache, Moving, value, token);
            await WarmKeyAsync(cache, Stationary, value, token);
        }

        internal static async Task WarmKeyAsync(IDatabase cache, string key, string value, CancellationToken token)
        {
            await ConfirmSetAsync(cache, key, value, token);
            await ConfirmGetAsync(cache, key, value, token);
        }
    }

    private static class RouteConvergence
    {
        internal static async Task<DynamicRouteMetrics.RespTraffic> WaitAsync(
            IDatabase cache,
            ServerProcess[] members,
            ServerProcess? offline,
            (string Key, string? Expected) probe,
            JsonArray evidence,
            CancellationToken token,
            DynamicRouteMetrics.RespTraffic? baseline = null)
        {
            var (key, expected) = probe;
            using var limit = CancellationTokenSource.CreateLinkedTokenSource(token);
            limit.CancelAfter(TimeSpan.FromSeconds(10));
            var start = Stopwatch.GetTimestamp();
            var initial = baseline ?? await DynamicRouteMetrics.ReadRespTrafficAsync(members, offline, limit.Token);
            var previous = initial;
            var consecutive = 0;
            var reads = 0;
            while (consecutive < 2)
            {
                var (observed, _) = await ReadWhenAvailableAsync(cache, key, limit.Token);
                if (expected != null)
                    _ = await Assert.That(observed).IsEqualTo((RedisValue)expected);

                var current = await DynamicRouteMetrics.ReadRespTrafficAsync(members, offline, limit.Token);
                var delta = current.Since(in previous);
                _ = await Assert.That(delta.Forwards).IsEqualTo(0L);
                consecutive = delta == new DynamicRouteMetrics.RespTraffic(1, 0, 0, 0, 0) ? consecutive + 1 : 0;
                previous = current;
                reads++;
            }

            var traffic = previous.Since(in initial);
            JsonNode sample = new JsonObject
            {
                ["phase"] = expected == null ? "before-set" : "after-set",
                ["durationMs"] = Stopwatch.GetElapsedTime(start).TotalMilliseconds,
                ["reads"] = reads,
                ["requests"] = traffic.Requests,
                ["redirects"] = traffic.Redirects,
                ["forwards"] = traffic.Forwards,
                ["askReplies"] = traffic.AskReplies,
                ["askingRequests"] = traffic.AskingRequests,
            };
            evidence.Add(sample);
            return previous;
        }
    }
}
