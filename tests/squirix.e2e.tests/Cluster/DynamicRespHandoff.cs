using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Client;
using Squirix.E2ETests.Fixtures;
using Squirix.E2ETests.Fixtures.ProcessHosting;
using Squirix.Server.TestKit.Mtls;
using Squirix.Server.TestKit.Networking;
using StackExchange.Redis;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;

namespace Squirix.E2ETests.Cluster;

/// <summary>Measures one moving and one stationary key through a real Redis client's recovery.</summary>
internal static class DynamicRespHandoff
{
    private const string Moving = "process4193";
    private const string Stationary = "{dynamic-join-stationary}resp";
    private const int Pairs = 32;

    internal static async Task RunAsync(string directory, Guid clusterId, DynamicProcessNode[] nodes, ServerProcess[] processes, RespHandoffTiming timing, CancellationToken token)
    {
        timing.Begin("connect and warm");
        await using var redis = await ConnectAsync(nodes, false, token);
        var cache = redis.GetDatabase();
        await WarmAsync(cache, "confirmed", token);
        var (sourceGroup, sourceEpoch, _) = await DynamicTopologyProbe.ReadOwnershipAsync(nodes[0].Uri, Moving, 1, token);
        var (stationaryGroup, stationaryEpoch, _) = await DynamicTopologyProbe.ReadOwnershipAsync(nodes[0].Uri, Stationary, 1, token);
        timing.Begin("before join samples");
        var before = await MeasureAsync(cache, processes, null, token);

        timing.Begin("native connect");
        var options = new SquirixClientOptions { ClusterRoutingEnabled = true, Endpoints = { nodes[0].Uri } };
        await using var sdk = await SquirixClient.ConnectAsync(options, DynamicProcessTls.CreateClientOptions(), token);
        var native = await sdk.GetCacheAsync<string>("route-probes", token);
        before["groups"] = await VerifyGroupRoutesAsync((native, cache), processes, null, (timing, "before join"), token);
        timing.Begin("prepare candidate");
        using var candidate = new DynamicProcessNode("resp-candidate")
        {
            RebalanceDiagnosticSlot = nodes[0].RebalanceDiagnosticSlot,
        };
        await File.WriteAllBytesAsync(Path.Join(directory, candidate.NodeId + ".pfx"), SharedClusterCertificates.GetNodePfx(candidate.NodeId), token);
        var joinTraffic = await DynamicRouteMetrics.ReadRespTrafficAsync(processes, null, token);
        timing.Begin("join candidate");
        var joinAt = Stopwatch.GetTimestamp();
        var observing = ObserveJoinAsync(cache, processes[0], sourceEpoch, token);
        await using var joined = await candidate.JoinAsync(directory, clusterId, nodes[^1], nodes.Length, token);
        ServerProcess[] members = [.. processes, joined];
        timing.Begin("wait for ownership change");
        var ((targetGroup, targetEpoch, targetVoters), observedAt, during) = await AwaitJoinAsync(observing, members);
        _ = await Assert.That(targetGroup).IsNotEqualTo(sourceGroup);
        _ = await Assert.That(Array.IndexOf(targetVoters, candidate.NodeId)).IsGreaterThanOrEqualTo(0);
        timing.Begin("validate cutover");
        var (retainedGroup, retainedEpoch, _) = await DynamicTopologyProbe.ReadOwnershipAsync(joined.Uri, Stationary, stationaryEpoch, token);
        _ = await Assert.That((retainedGroup, retainedEpoch)).IsEqualTo((stationaryGroup, stationaryEpoch));
        await AddJoinTrafficAsync(during, members, joinTraffic, token);
        timing.Begin("after move samples");
        var cutover = await MeasureAsync(cache, members, null, token);
        cutover["groups"] = await VerifyGroupRoutesAsync((native, cache), members, null, (timing, "after move"), token);
        var (offline, recovery) = await RecoverAsync(cache, members, (joined.Uri, targetEpoch), timing, token);
        timing.Begin("after exit samples");
        var after = await MeasureAsync(cache, members, offline, token);
        after["groups"] = await VerifyGroupRoutesAsync((native, cache), members, offline, (timing, "after exit"), token);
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

    internal static async Task<(double Milliseconds, int Refusals)> MeasureCommandAsync<TState>(
        TState state, Func<TState, CancellationToken, Task> operation, CancellationToken token)
    {
        var refusals = 0;
        while (true)
        {
            var start = Stopwatch.GetTimestamp();
            try
            {
                await operation(state, token);
                return (Stopwatch.GetElapsedTime(start).TotalMilliseconds, refusals);
            }
            catch (RedisServerException error) when (IsSlotRefusal(error))
            {
                refusals++;
                await Task.Delay(TimeSpan.FromMilliseconds(100), TimeProvider.System, token);
            }
        }
    }

    internal static Task<ConnectionMultiplexer> ConnectAsync(DynamicProcessNode[] nodes, bool allowAdmin, CancellationToken token)
    {
        var options = new ConfigurationOptions
        {
            AbortOnConnectFail = true,
            AllowAdmin = allowAdmin,
            Ssl = true,
            SslHost = "localhost",
            Protocol = RedisProtocol.Resp3,
        };
        foreach (var node in nodes)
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

    private static async Task<JsonArray> VerifyGroupRoutesAsync(
        (ICache<string> Native, IDatabase Resp) clients, ServerProcess[] members, ServerProcess? offline, (RespHandoffTiming Timing, string Phase) stage, CancellationToken token)
    {
        var seed = ReferenceEquals(members[0], offline) ? members[1] : members[0];
        stage.Timing.Begin($"{stage.Phase} discover routes");
        var keys = await DynamicTopologyProbe.ReadGroupKeysAsync(seed.Uri, members.Length, token);
        var evidence = new JsonArray();
        foreach (var (group, tag) in keys)
        {
            stage.Timing.Begin($"{stage.Phase} group {group} Native");
            var key = "route:{" + tag + "}";
            var value = Guid.NewGuid().ToString("N");
            _ = await Eventually.SucceedsAsync(
                (clients.Native, Key: key), static (state, stopping) => state.Native.GetValueAsync(state.Key, stopping), TimeSpan.FromSeconds(20), [], token);
            var convergence = new JsonArray();
            if (offline == null)
                _ = await ReadWhenAvailableAsync(clients.Resp, key, token);

            var (nativeDirect, nativeForwards) = await DynamicRouteMetrics.SumAsync(members, offline, token);
            await clients.Native.SetAsync(key, value, cancellationToken: token);
            var (writtenDirect, writtenForwards) = await DynamicRouteMetrics.SumAsync(members, offline, token);
            _ = await Assert.That((writtenDirect - nativeDirect, writtenForwards - nativeForwards)).IsEqualTo((1L, 0L));
            var read = await clients.Native.GetValueAsync(key, token);
            _ = await Assert.That((read.Found, read.Value)).IsEqualTo((true, value));
            var (servedDirect, servedForwards) = await DynamicRouteMetrics.SumAsync(members, offline, token);
            _ = await Assert.That((servedDirect - writtenDirect, servedForwards - writtenForwards)).IsEqualTo((1L, 0L));

            stage.Timing.Begin($"{stage.Phase} group {group} RESP write route");
            var before = offline == null
                ? await DynamicRouteMetrics.ReadRespTrafficAsync(members, offline, token)
                : await RouteConvergence.WaitAsync(clients.Resp, members, offline, key, null, convergence, token);
            await ConfirmSetAsync(clients.Resp, key, value, token);
            var set = await DynamicRouteMetrics.ReadRespTrafficAsync(members, offline, token);
            var direct = new DynamicRouteMetrics.RespTraffic(1, 0, 0, 0, 0);
            var writeTraffic = set.Since(in before);
            _ = await Assert.That(writeTraffic).IsEqualTo(direct);

            // A successful SET can precede RESP route convergence after either handoff or election.
            stage.Timing.Begin($"{stage.Phase} group {group} RESP read route");
            var ready = await RouteConvergence.WaitAsync(clients.Resp, members, offline, key, value, convergence, token);
            await ConfirmGetAsync(clients.Resp, key, value, token);
            var readTraffic = (await DynamicRouteMetrics.ReadRespTrafficAsync(members, offline, token)).Since(in ready);
            _ = await Assert.That(readTraffic).IsEqualTo(direct);
            JsonNode observation = new JsonObject
            {
                ["group"] = group,
                ["key"] = key,
                ["nativeRequests"] = servedDirect - nativeDirect,
                ["respRequests"] = writeTraffic.Requests + readTraffic.Requests,
                ["forwards"] = writeTraffic.Forwards + readTraffic.Forwards + servedForwards - nativeForwards,
                ["redirects"] = writeTraffic.Redirects + readTraffic.Redirects,
                ["convergence"] = convergence,
            };
            evidence.Add(observation);
        }

        return evidence;
    }

    private static async Task<T> AwaitJoinAsync<T>(Task<T> observation, ServerProcess[] members)
    {
        try
        {
            return await observation;
        }
        catch (RedisServerException error) when (string.Equals(error.Message, "ERR commit outcome unknown", StringComparison.Ordinal) || string.Equals(error.Message, "ERR cache operation unavailable", StringComparison.Ordinal))
        {
            // Capture the server-side cause without retrying the failed operation.
            var marker = string.Equals(error.Message, "ERR commit outcome unknown", StringComparison.Ordinal) ? "Replica commit outcome is unknown" : "RESP cache operation unavailable";
            var details = new System.Text.StringBuilder(error.Message);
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

    private static async Task WarmAsync(IDatabase cache, string value, CancellationToken token)
    {
        await WarmKeyAsync(cache, Moving, value, token);
        await WarmKeyAsync(cache, Stationary, value, token);
    }

    private static async Task WarmKeyAsync(IDatabase cache, string key, string value, CancellationToken token)
    {
        await ConfirmSetAsync(cache, key, value, token);
        await ConfirmGetAsync(cache, key, value, token);
    }

    private static async Task<((string GroupId, ulong Epoch, string[] Voters) Placement, long ObservedAt, JsonObject Samples)> ObserveJoinAsync(
        IDatabase cache, ServerProcess inspection, ulong epoch, CancellationToken token)
    {
        var pace = ReadJoinPace();
        var placement = DynamicTopologyProbe.ReadOwnershipAsync(inspection.Uri, Moving, epoch + 1, token);
        var reads = new List<double>();
        var writes = new List<double>();
        var stationaryPairs = 0;
        var stationaryRefusals = 0;
        var unavailable = 0;
        var start = Stopwatch.GetTimestamp();
        do
        {
            var (_, refusedSet) = await MeasureCommandAsync(
                cache, static (client, ct) => ConfirmSetAsync(client, Stationary, "confirmed", ct), token);
            var (_, refusedGet) = await MeasureCommandAsync(
                cache, static (client, ct) => ConfirmGetAsync(client, Stationary, "confirmed", ct), token);
            stationaryRefusals += refusedSet + refusedGet;
            stationaryPairs++;
            try
            {
                var read = Stopwatch.GetTimestamp();
                _ = await Assert.That(await cache.StringGetAsync(Moving).WaitAsync(token)).IsEqualTo((RedisValue)"confirmed");
                reads.Add(Stopwatch.GetElapsedTime(read).TotalMilliseconds);
                var write = Stopwatch.GetTimestamp();
                _ = await Assert.That(await cache.StringSetAsync(Moving, "confirmed").WaitAsync(token)).IsTrue();
                writes.Add(Stopwatch.GetElapsedTime(write).TotalMilliseconds);
            }
            catch (Exception error) when (IsTransition(error))
            {
                unavailable++;
            }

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
            ["movingRetries"] = unavailable,
            ["movingReadsP99Ms"] = reads[(((reads.Count * 99) + 99) / 100) - 1],
            ["movingWritesP99Ms"] = writes[(((writes.Count * 99) + 99) / 100) - 1],
            ["movingWritesPerSecond"] = writes.Count / Stopwatch.GetElapsedTime(start, observedAt).TotalSeconds,
            ["stationaryRefusals"] = stationaryRefusals,
            ["stationaryReads"] = stationaryPairs,
            ["stationaryWrites"] = stationaryPairs,
        };
        return (moved, observedAt, samples);
    }

    private static TimeSpan ReadJoinPace()
    {
        var pace = int.Parse(Environment.GetEnvironmentVariable("SQUIRIX_RESP_JOIN_PACE_MS") ?? "100", CultureInfo.InvariantCulture);
        return pace >= 0 ? TimeSpan.FromMilliseconds(pace) : throw new InvalidDataException("The join pace must be nonnegative.");
    }

    private static async Task ReportStalledPlacementAsync(
        ServerProcess inspection, (int MovingReads, int MovingWrites, int StationaryPairs) work, CancellationToken token)
    {
        var layout = await DynamicTopologyProbe.DescribeAsync(inspection.Uri, Moving, token);
        var workSummary = string.Create(
            CultureInfo.InvariantCulture,
            $"Moving GET={work.MovingReads}, SET={work.MovingWrites}, stationary pairs={work.StationaryPairs}.");
        await Console.Out.WriteLineAsync(workSummary.AsMemory(), token);
        await Console.Out.WriteLineAsync(layout.AsMemory(), token);
    }

    private static async Task AddJoinTrafficAsync(
        JsonObject samples, ServerProcess[] members, DynamicRouteMetrics.RespTraffic before, CancellationToken token)
    {
        var traffic = (await DynamicRouteMetrics.ReadRespTrafficAsync(members, null, token)).Since(in before);
        samples["requests"] = traffic.Requests;
        samples["redirects"] = traffic.Redirects;
        samples["forwards"] = traffic.Forwards;
        samples["askReplies"] = traffic.AskReplies;
        samples["askingRequests"] = traffic.AskingRequests;
        _ = await Assert.That(traffic.Forwards).IsEqualTo(0L);
    }

    private static async Task<JsonObject> MeasureAsync(IDatabase cache, ServerProcess[] members, ServerProcess? offline, CancellationToken token)
    {
        // Confirm the paths with reads so warm-up cannot repeat a mutation with an unknown outcome.
        var (moving, _) = await ReadWhenAvailableAsync(cache, Moving, token);
        var (stationary, _) = await ReadWhenAvailableAsync(cache, Stationary, token);
        _ = await Assert.That(moving).IsEqualTo((RedisValue)"confirmed");
        _ = await Assert.That(stationary).IsEqualTo((RedisValue)"confirmed");
        var observer = E2EThrowHelper.Required(Array.Find(members, process => process != offline), "No topology observer survived.");
        var routesBefore = await DescribeMeasuredRoutesAsync(observer.Uri, token);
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
            var key = (i & 1) == 0 ? Moving : Stationary;
            var (write, refusedWrite) = await MeasureCommandAsync(
                (Cache: cache, Key: key), static (state, ct) => ConfirmSetAsync(state.Cache, state.Key, "confirmed", ct), window.Token);
            var (read, refusedRead) = await MeasureCommandAsync(
                (Cache: cache, Key: key), static (state, ct) => ConfirmGetAsync(state.Cache, state.Key, "confirmed", ct), window.Token);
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

    private static async Task VerifyMeasuredTrafficAsync(
        Uri observer,
        ServerProcess? offline,
        string routesBefore,
        DynamicRouteMetrics.RespTraffic traffic,
        DynamicRouteMetrics.RespTraffic expected,
        CancellationToken token)
    {
        if (traffic != expected)
        {
            var routesAfter = await DescribeMeasuredRoutesAsync(observer, token);
            var phase = offline == null ? "after cutover" : $"after stopping {offline.Uri}";
            await Console.Out.WriteLineAsync(
                $"RESP traffic {phase}. Observer {observer}. Expected {expected}, observed {traffic}.{Environment.NewLine}Before:{Environment.NewLine}{routesBefore}{Environment.NewLine}After:{Environment.NewLine}{routesAfter}".AsMemory(),
                token);
        }

        _ = await Assert.That(traffic).IsEqualTo(expected);
    }

    private static async Task<string> DescribeMeasuredRoutesAsync(Uri observer, CancellationToken token)
    {
        using var limit = CancellationTokenSource.CreateLinkedTokenSource(token);
        limit.CancelAfter(TimeSpan.FromSeconds(8));
        var moving = DynamicTopologyProbe.Diagnostics.ReadObservationAsync(observer, Moving, limit.Token);
        var stationary = DynamicTopologyProbe.Diagnostics.ReadObservationAsync(observer, Stationary, limit.Token);
        var routes = await Task.WhenAll(moving, stationary);
        token.ThrowIfCancellationRequested();
        return $"Moving key:{Environment.NewLine}{routes[0]}{Environment.NewLine}Stationary key:{Environment.NewLine}{routes[1]}";
    }

    private static async Task ConfirmSetAsync(IDatabase cache, string key, string value, CancellationToken token) =>
        _ = await Assert.That(await cache.StringSetAsync(key, value).WaitAsync(token)).IsTrue();

    private static async Task ConfirmGetAsync(IDatabase cache, string key, string value, CancellationToken token) =>
        _ = await Assert.That(await cache.StringGetAsync(key).WaitAsync(token)).IsEqualTo((RedisValue)value);

    private static bool IsSlotRefusal(RedisServerException error) =>
        string.Equals(error.Message, "TRYAGAIN Slot transfer or election in progress", StringComparison.Ordinal);

    private static async Task<(ServerProcess Offline, JsonObject Evidence)> RecoverAsync(
        IDatabase cache, ServerProcess[] members, (Uri Inspection, ulong Epoch) placement, RespHandoffTiming timing, CancellationToken token)
    {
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
        var redirects = await ConfirmDirectRoutesAsync(cache, members, offline, token);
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

    private static async Task<long> ConfirmDirectRoutesAsync(IDatabase cache, ServerProcess[] members, ServerProcess offline, CancellationToken token)
    {
        using var limit = CancellationTokenSource.CreateLinkedTokenSource(token);
        limit.CancelAfter(TimeSpan.FromSeconds(10));
        var previous = await DynamicRouteMetrics.ReadRespTrafficAsync(members, offline, limit.Token);
        var redirects = 0L;
        var consecutive = 0;
        while (consecutive < 2)
        {
            var (moving, _) = await ReadWhenAvailableAsync(cache, Moving, limit.Token);
            var (stationary, _) = await ReadWhenAvailableAsync(cache, Stationary, limit.Token);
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

    private static async Task<(Uri Endpoint, ulong Term, long ObservedAt)> ObserveAuthorityAsync(
        Uri survivor, ulong epoch, Uri former, CancellationToken token)
    {
        var (endpoint, term) = await DynamicTopologyProbe.FindLeaderAsync(survivor, Moving, epoch, former, token);
        return (endpoint, term, Stopwatch.GetTimestamp());
    }

    private static bool IsTransition(Exception error) =>
        error is RedisConnectionException or RedisTimeoutException ||
        (error is RedisServerException &&
         (error.Message.StartsWith("TRYAGAIN", StringComparison.Ordinal) ||
          (error.Message.StartsWith("Key has MOVED to Endpoint ", StringComparison.Ordinal) &&
           error.Message.Contains("CommandFlags.NoRedirect", StringComparison.Ordinal))));

    private static ServerProcess ThrowUnknownLeader() =>
        throw new InvalidOperationException("The moved slot leader was not provisioned.");

    private static async Task SaveAsync(string directory, int replicas, JsonObject evidence, CancellationToken token)
    {
        var results = Environment.GetEnvironmentVariable("SQUIRIX_DYNAMIC_TEST_RESULTS") ?? directory;
        _ = Directory.CreateDirectory(results);
        var path = Path.Join(results, replicas.ToString(CultureInfo.InvariantCulture) + "-replicas-resp-handoff.json");
        await File.WriteAllTextAsync(path, evidence.ToJsonString(), token);
    }

    private static class RouteConvergence
    {
        internal static async Task<DynamicRouteMetrics.RespTraffic> WaitAsync(
            IDatabase cache, ServerProcess[] members, ServerProcess? offline, string key, string? expected, JsonArray evidence, CancellationToken token)
        {
            using var limit = CancellationTokenSource.CreateLinkedTokenSource(token);
            limit.CancelAfter(TimeSpan.FromSeconds(10));
            var start = Stopwatch.GetTimestamp();
            var initial = await DynamicRouteMetrics.ReadRespTrafficAsync(members, offline, limit.Token);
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
