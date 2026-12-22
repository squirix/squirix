using System;
using System.IO;
using System.Text;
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
        var (sourceGroup, sourceEpoch, _) = await DynamicTopologyProbe.ReadOwnershipAsync(nodes[0].Uri, NativeKey, 1, token);
        var (respGroup, respEpoch, _) = await DynamicTopologyProbe.ReadOwnershipAsync(nodes[0].Uri, RespKey, 1, token);
        _ = await Assert.That((respGroup, respEpoch)).IsEqualTo((sourceGroup, sourceEpoch));
        _ = await Assert.That((await native.GetValueAsync(NativeKey, token)).Found).IsFalse();
        _ = await Assert.That((await resp.StringGetAsync(RespKey).WaitAsync(token)).IsNull).IsTrue();
        await WriteAndReadAsync((native, binary, resp), ("native-pre-join", "resp-pre-join"), token);
        await VerifyScanPagesAsync(native, token);
        await NativeOperationProbe.VerifyAsync(await sdk.GetCacheAsync<string>("operation-probe", token), true, token);

        using var candidate = new DynamicProcessNode("d");
        await File.WriteAllBytesAsync(Path.Join(directory, "d.pfx"), SharedClusterCertificates.GetNodePfx(candidate.NodeId), token);
        await using var joined = await candidate.JoinAsync(directory, clusterId, nodes[0], nodes.Length, token);
        await DynamicWholeBalanceTests.RequestExpansionAsync(directory, clusterId, nodes, candidate, token);
        var (targetGroup, targetEpoch, targetVoters) = await WaitForTransferAsync(processes, sourceEpoch + 2, token);
        _ = await Assert.That(targetEpoch).IsEqualTo(sourceEpoch + 2);
        _ = await Assert.That(targetGroup).IsNotEqualTo(sourceGroup);
        _ = await Assert.That(Array.IndexOf(targetVoters, candidate.NodeId)).IsGreaterThanOrEqualTo(0);
        var (respTarget, respTargetEpoch, respVoters) = await DynamicTopologyProbe.ReadOwnershipAsync(nodes[0].Uri, RespKey, targetEpoch, token);
        _ = await Assert.That((respTarget, respTargetEpoch)).IsEqualTo((targetGroup, targetEpoch));
        _ = await Assert.That(respVoters.AsSpan().SequenceEqual(targetVoters)).IsTrue();
        _ = await Assert.That(Array.IndexOf(targetVoters, nodes[0].NodeId)).IsEqualTo(-1);
        await ReadAsync((native, binary, resp), ("native-pre-join", "resp-pre-join"), token);
        await WriteAndReadAsync((native, binary, resp), ("native-before-stop", "resp-before-stop"), token);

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
            using var diagnostics = new CancellationTokenSource(TimeSpan.FromSeconds(5), TimeProvider.System);
            var view = await DynamicTopologyProbe.Diagnostics.ReadObservationAsync(processes[0].Uri, NativeKey, diagnostics.Token);
            foreach (var process in processes)
                await process.StopAsync(diagnostics.Token);
            foreach (var process in processes)
                await Console.Out.WriteLineAsync((await process.ReadOutputTailAsync()).AsMemory(), diagnostics.Token);
            throw new TimeoutException($"Documented expansion did not reach epoch {minimumEpoch}. {view}", error);
        }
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
