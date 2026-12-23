using System;
using System.IO;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Caching.Distributed;
using Microsoft.Extensions.Options;
using Squirix.Client;
using Squirix.E2ETests.Fixtures;
using Squirix.E2ETests.Fixtures.ProcessHosting;
using Squirix.Extensions.Caching;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Mtls;
using Squirix.Server.TestKit.Networking;
using Squirix.Transport;
using StackExchange.Redis;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.E2ETests.Cluster;

/// <summary>Rehearses the documented RF3 deployment and client checks.</summary>
[NotInParallel]
[Explicit]
public sealed class DynamicDocumentationTests
{
    private static readonly string NativeKey = RangeProcessKeys.Moving("docs-native-");
    private static readonly string RespKey = RangeProcessKeys.Moving("docs-resp-");

    /// <summary>Both protocols retain their confirmed writes across a fourth node joining and a new range leader being elected.</summary>
    /// <param name="token">The test cancellation token.</param>
    /// <returns>The deployment and verification task.</returns>
    [Test]
    [Timeout(55_000)]
    public Task DocumentedBootstrapAndFailover(CancellationToken token) =>
        DynamicProcessTests.RunAsync(3, DynamicProcessTests.Scenario.Documentation, token);

    internal static async Task VerifyAsync(string directory, Guid clusterId, DynamicProcessNode[] nodes, ServerProcess[] processes, CancellationToken token)
    {
        var options = new SquirixClientOptions { ClusterRoutingEnabled = true };
        foreach (var node in nodes)
            options.Endpoints.Add(node.Uri);

        await using var sdk = await SquirixClient.ConnectAsync(options, DynamicProcessTls.CreateClientOptions(), token);
        var native = await sdk.GetCacheAsync<string>("docs", token);
        var binary = await sdk.GetCacheAsync<byte[]>("resp", token);
        await using var redis = await DynamicRespHandoff.ConnectAsync([nodes[0]], false, token);
        var resp = redis.GetDatabase();
        var (sourceGroup, sourceEpoch) = await CheckInitialAsync(nodes[0], (native, binary, resp), token);
        await NativeOperationProbe.VerifyAsync(await sdk.GetCacheAsync<string>("operation-probe", token), true, token);

        await using var distributed = OpenAdapter(nodes[0]);
        var policy = new DistributedCacheEntryOptions
        {
            AbsoluteExpirationRelativeToNow = TimeSpan.FromMinutes(5),
            SlidingExpiration = TimeSpan.FromMinutes(2),
        };
        byte[] payload = [0, 255, 128];
        await distributed.SetAsync(NativeKey, payload, policy, token);
        payload[0] = 1;

        using var candidate = new DynamicProcessNode("d");
        await File.WriteAllBytesAsync(Path.Join(directory, "d.pfx"), SharedClusterCertificates.GetNodePfx(candidate.NodeId), token);
        await using var joined = await candidate.JoinAsync(directory, clusterId, nodes[0], nodes.Length, token);
        await DynamicWholeBalanceTests.RequestExpansionAsync(directory, clusterId, nodes, candidate, token);
        var (targetGroup, targetEpoch, targetVoters) = await WaitForTransferAsync(processes, sourceEpoch + 2, token);
        await VerifyPlacementAsync(nodes[0], candidate, (sourceGroup, sourceEpoch), (targetGroup, targetEpoch, targetVoters), token);
        await ReadAsync((native, binary, resp), ("native-pre-join", "resp-pre-join"), token);
        await WriteAndReadAsync((native, binary, resp), ("native-before-stop", "resp-before-stop"), token);

        await distributed.RefreshAsync(NativeKey, token);
        await VerifyTransferredAdapterAsync(candidate, policy, token);

        var (primary, term) = await DynamicTopologyProbe.FindLeaderAsync(nodes[0].Uri, NativeKey, targetEpoch, null, token);
        DynamicProcessNode[] members = [.. nodes, candidate];
        var owner = FindMember(members, primary);
        await VerifyLeaderReadAsync(owner, targetVoters, token);
        await DynamicProcessTests.FindProcess([.. processes, joined], primary).StopAsync(token);

        var survivor = primary == nodes[0].Uri ? nodes[1] : nodes[0];
        var (successor, successorTerm) = await DynamicTopologyProbe.FindLeaderAsync(survivor.Uri, NativeKey, targetEpoch, primary, token);
        _ = await Assert.That(successorTerm).IsGreaterThan(term);
        var replacement = FindMember(members, successor);
        await VerifyLeaderReadAsync(replacement, targetVoters, token);
        await ReadAsync((native, binary, resp), ("native-before-stop", "resp-before-stop"), token);
        await WriteAndReadAsync((native, binary, resp), ("native-after-failover", "resp-after-failover"), token);
        await VerifyAdapterRecoveryAsync(replacement, distributed, policy, token);
        await VerifyMixedSeedsAsync(replacement.Uri, native, token);
    }

    private static async Task<(string Group, ulong Epoch)> CheckInitialAsync(
        DynamicProcessNode seed,
        (ICache<string> Native, ICache<byte[]> Binary, IDatabase Resp) clients,
        CancellationToken token)
    {
        var (native, binary, resp) = clients;
        var (sourceGroup, sourceEpoch, _) = await DynamicTopologyProbe.ReadOwnershipAsync(seed.Uri, NativeKey, 1, token);
        var (respGroup, respEpoch, _) = await DynamicTopologyProbe.ReadOwnershipAsync(seed.Uri, RespKey, 1, token);
        _ = await Assert.That((respGroup, respEpoch)).IsEqualTo((sourceGroup, sourceEpoch));
        _ = await Assert.That((await native.GetValueAsync(NativeKey, token)).Found).IsFalse();
        _ = await Assert.That((await resp.StringGetAsync(RespKey).WaitAsync(token)).IsNull).IsTrue();
        await WriteAndReadAsync((native, binary, resp), ("native-pre-join", "resp-pre-join"), token);
        await VerifyScanPagesAsync(native, token);
        return (sourceGroup, sourceEpoch);
    }

    private static async Task VerifyPlacementAsync(
        DynamicProcessNode seed,
        DynamicProcessNode candidate,
        (string SourceGroup, ulong SourceEpoch) initial,
        (string TargetGroup, ulong TargetEpoch, string[] TargetVoters) placement,
        CancellationToken token)
    {
        var (sourceGroup, sourceEpoch) = initial;
        var (targetGroup, targetEpoch, targetVoters) = placement;
        _ = await Assert.That(targetEpoch).IsEqualTo(sourceEpoch + 2);
        _ = await Assert.That(targetGroup).IsNotEqualTo(sourceGroup);
        _ = await Assert.That(Array.IndexOf(targetVoters, candidate.NodeId)).IsGreaterThanOrEqualTo(0);
        var (respTarget, respTargetEpoch, respVoters) = await DynamicTopologyProbe.ReadOwnershipAsync(seed.Uri, RespKey, targetEpoch, token);
        _ = await Assert.That((respTarget, respTargetEpoch)).IsEqualTo((targetGroup, targetEpoch));
        _ = await Assert.That(respVoters.AsSpan().SequenceEqual(targetVoters)).IsTrue();
        _ = await Assert.That(Array.IndexOf(targetVoters, seed.NodeId)).IsEqualTo(-1);
    }

    private static async Task VerifyAdapterRecoveryAsync(
        DynamicProcessNode replacement,
        SquirixDistributedCache distributed,
        DistributedCacheEntryOptions policy,
        CancellationToken token)
    {
        await using var witness = OpenAdapter(replacement);
        var recovered = await witness.GetAsync(NativeKey, token);
        _ = await Assert.That(recovered.AsSpan().SequenceEqual(new byte[] { 3, 2, 1 })).IsTrue();
        await distributed.RemoveAsync(NativeKey, token);
        await witness.RefreshAsync(NativeKey, token);
        _ = await Assert.That(await witness.GetAsync(NativeKey, token)).IsNull();
        await witness.SetAsync(NativeKey, [42], policy, token);
        await VerifyRecreatedAdapterAsync(distributed);
        _ = await Assert.That(await witness.GetAsync(NativeKey, token)).IsNull();
    }

    private static async Task VerifyMixedSeedsAsync(Uri dynamicSeed, ICache<string> native, CancellationToken token)
    {
        await using var standalone = await ServerProcess.StartAsync(
            false,
            token,
            static async (start, stopping) =>
            {
                var certificate = Path.Join(start.WorkingDirectory, "localhost.pfx");
                await DynamicProcessTls.WriteCertificateAsync(certificate, stopping);
                start.Environment["SQUIRIX_TLS_CERTIFICATE_PATH"] = certificate;
                _ = start.Environment.Remove("SQUIRIX_TLS_CERTIFICATE_PASSWORD");
            },
            tls: DynamicProcessTls.CreateClientOptions());
        var localOptions = new SquirixClientOptions { Endpoints = { standalone.Uri } };
        await using var local = await SquirixClient.ConnectAsync(localOptions, DynamicProcessTls.CreateClientOptions(), token);
        var isolated = await local.GetCacheAsync<string>("docs", token);
        await isolated.SetAsync(NativeKey, "local-only", cancellationToken: token);

        var wrongFirst = new SquirixClientOptions { ClusterRoutingEnabled = true, Endpoints = { standalone.Uri, dynamicSeed } };
        await using (var client = await SquirixClient.ConnectAsync(wrongFirst, DynamicProcessTls.CreateClientOptions(), token))
        {
            var cache = await client.GetCacheAsync<string>("docs", token);
            var refusal = await NodeAsyncAssert.ThrowsAsync<SquirixTransportException>(
                cache.SetAsync(NativeKey, "must-not-commit", cancellationToken: token), TimeSpan.FromSeconds(5), TimeProvider.System, token);
            _ = await Assert.That(refusal.StatusCode).IsEqualTo(CacheTransportStatusCode.Unimplemented);
        }

        _ = await Assert.That((await isolated.GetValueAsync(NativeKey, token)).Value).IsEqualTo("local-only");
        _ = await Assert.That((await native.GetValueAsync(NativeKey, token)).Value).IsEqualTo("native-after-failover");
        var clusterFirst = new SquirixClientOptions { ClusterRoutingEnabled = true, Endpoints = { dynamicSeed, standalone.Uri } };
        ICache<string> route;
        await using (var routed = await SquirixClient.ConnectAsync(clusterFirst, DynamicProcessTls.CreateClientOptions(), token))
        {
            route = await routed.GetCacheAsync<string>("docs", token);
            await route.SetAsync(NativeKey, "cluster-only", cancellationToken: token);
        }

        _ = await NodeAsyncAssert.ThrowsAsync<ObjectDisposedException>(
            WriteAfterDisposalAsync(), TimeSpan.FromSeconds(5), TimeProvider.System, token);
        _ = await Assert.That((await native.GetValueAsync(NativeKey, token)).Value).IsEqualTo("cluster-only");
        _ = await Assert.That((await isolated.GetValueAsync(NativeKey, token)).Value).IsEqualTo("local-only");

        // Capture synchronous validation failures as well as faulted tasks.
        async Task WriteAfterDisposalAsync()
        {
            await route.SetAsync(NativeKey, "disposed", cancellationToken: token);
        }
    }

    private static SquirixDistributedCache OpenAdapter(DynamicProcessNode seed)
    {
        var options = new SquirixCacheOptions { CacheName = "docs-distributed" };
        options.ClientOptions.ClusterRoutingEnabled = true;
        options.ClientOptions.Endpoints.Add(seed.Uri);
        return new SquirixDistributedCache(Options.Create(options), DynamicProcessTls.CreateClientOptions());
    }

    private static async Task VerifyTransferredAdapterAsync(DynamicProcessNode candidate, DistributedCacheEntryOptions policy, CancellationToken token)
    {
        await using var observer = OpenAdapter(candidate);

        // Bind the synchronous adapter contract explicitly, then confirm the write through the asynchronous API.
        Action<string> refresh = observer.Refresh;
        Func<string, byte[]?> get = observer.Get;
        Action<string, byte[], DistributedCacheEntryOptions> set = observer.Set;
        refresh(NativeKey);
        var transferred = get(NativeKey);
        _ = await Assert.That(transferred.AsSpan().SequenceEqual(new byte[] { 0, 255, 128 })).IsTrue();
        set(NativeKey, [3, 2, 1], policy);
        var updated = await observer.GetAsync(NativeKey, token);
        _ = await Assert.That(updated.AsSpan().SequenceEqual(new byte[] { 3, 2, 1 })).IsTrue();
    }

    private static async Task VerifyRecreatedAdapterAsync(SquirixDistributedCache original)
    {
        Func<string, byte[]?> get = original.Get;
        Action<string> remove = original.Remove;
        var recreated = get(NativeKey);
        _ = await Assert.That(recreated.AsSpan().SequenceEqual(new byte[] { 42 })).IsTrue();
        remove(NativeKey);
    }

    private static async Task<(string GroupId, ulong Epoch, string[] Voters)> WaitForTransferAsync(
        ServerProcess[] processes, ulong minimumEpoch, CancellationToken token)
    {
        using var limit = CancellationTokenSource.CreateLinkedTokenSource(token);
        limit.CancelAfter(TimeSpan.FromSeconds(25));
        try
        {
            return await DynamicTopologyProbe.ReadOwnershipAsync(processes[0].Uri, NativeKey, minimumEpoch, limit.Token);
        }
        catch (OperationCanceledException error) when (!token.IsCancellationRequested)
        {
            var view = await InspectTimeoutAsync(processes);
            throw new TimeoutException($"Documented expansion did not reach epoch {minimumEpoch}. {view}", error);
        }
    }

    private static async Task<string> InspectTimeoutAsync(ServerProcess[] processes)
    {
        using var diagnostics = new CancellationTokenSource(TimeSpan.FromSeconds(5), TimeProvider.System);
        var view = await DynamicTopologyProbe.Diagnostics.ReadObservationAsync(processes[0].Uri, NativeKey, diagnostics.Token);
        foreach (var process in processes)
            await process.StopAsync(diagnostics.Token);
        foreach (var process in processes)
            await Console.Out.WriteLineAsync((await process.ReadOutputTailAsync()).AsMemory(), diagnostics.Token);
        return $"{view}";
    }

    private static async Task VerifyScanPagesAsync(ICache<string> cache, CancellationToken token)
    {
        var second = RangeProcessKeys.Moving("docs-second");
        await cache.SetAsync(second, "second", cancellationToken: token);
        var firstPage = await cache.ScanAsync(1, cancellationToken: token);
        _ = await Assert.That(firstPage.Keys.Length).IsEqualTo(1);
        _ = await Assert.That(firstPage.Keys[0]).IsEqualTo(NativeKey);
        _ = await Assert.That(firstPage.NextCursor).IsNotNull();

        var next = await cache.ScanAsync(1, firstPage.NextCursor, token);
        _ = await Assert.That(next.Keys.Length).IsEqualTo(1);
        _ = await Assert.That(next.Keys[0]).IsEqualTo(second);
    }

    private static async Task VerifyLeaderReadAsync(DynamicProcessNode leader, string[] voters, CancellationToken token)
    {
        _ = await Assert.That(Array.IndexOf(voters, leader.NodeId)).IsGreaterThanOrEqualTo(0);
        await using var redis = await DynamicRespHandoff.ConnectAsync([leader], false, token);
        var (value, _) = await DynamicRespHandoff.ReadWhenAvailableAsync(redis.GetDatabase(), RespKey, token);
        _ = await Assert.That(value).IsEqualTo((RedisValue)"resp-before-stop");
    }

    private static DynamicProcessNode FindMember(DynamicProcessNode[] members, Uri endpoint)
    {
        foreach (var node in members)
        {
            if (node.Uri == endpoint)
                return node;
        }

        throw new InvalidOperationException("Native discovery advertised a primary outside the cluster.");
    }

    private static async Task WriteAndReadAsync(
        (ICache<string> Native, ICache<byte[]> Binary, IDatabase Resp) clients, (string Native, string Resp) expected, CancellationToken token)
    {
        await clients.Native.SetAsync(NativeKey, expected.Native, cancellationToken: token);
        _ = await Assert.That(await clients.Resp.StringSetAsync(RespKey, expected.Resp).WaitAsync(token)).IsTrue();
        await ReadAsync(clients, expected, token);
    }

    private static async Task ReadAsync(
        (ICache<string> Native, ICache<byte[]> Binary, IDatabase Resp) clients, (string Native, string Resp) expected, CancellationToken token)
    {
        var native = await Eventually.SucceedsAsync(
            clients.Native, static (cache, stopping) => cache.GetValueAsync(NativeKey, stopping), TimeSpan.FromSeconds(10), [], token);
        var (resp, _) = await DynamicRespHandoff.ReadWhenAvailableAsync(clients.Resp, RespKey, token);
        _ = await Assert.That(native.Found).IsTrue();
        _ = await Assert.That(native.Value).IsEqualTo(expected.Native);
        var crossRead = await clients.Binary.GetValueAsync(RespKey, token);
        _ = await Assert.That(crossRead.Found).IsTrue();
        _ = await Assert.That(crossRead.Value.AsSpan().SequenceEqual(Encoding.UTF8.GetBytes(expected.Resp))).IsTrue();
        _ = await Assert.That(resp).IsEqualTo((RedisValue)expected.Resp);
    }
}
