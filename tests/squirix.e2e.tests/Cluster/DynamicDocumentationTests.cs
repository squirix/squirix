using System;
using System.IO;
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
    private const string NativeKey = "process4193";
    private const string RespKey = "probe:{process4193}";

    /// <summary>Both protocols retain their confirmed writes across a fourth node joining and a new slot primary being elected.</summary>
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
        await using var redis = await DynamicRespHandoff.ConnectAsync(nodes, true, token);
        var resp = redis.GetDatabase();
        var (sourceGroup, sourceEpoch, _) = await DynamicTopologyProbe.ReadOwnershipAsync(nodes[0].Uri, NativeKey, 1, token);
        _ = await Assert.That((int)await resp.ExecuteAsync("CLUSTER", "KEYSLOT", NativeKey).WaitAsync(token)).IsEqualTo(0);
        _ = await Assert.That((int)await resp.ExecuteAsync("CLUSTER", "KEYSLOT", RespKey).WaitAsync(token)).IsEqualTo(0);
        _ = await Assert.That((await native.GetValueAsync(NativeKey, token)).Found).IsFalse();
        _ = await Assert.That((await resp.StringGetAsync(RespKey).WaitAsync(token)).IsNull).IsTrue();
        await WriteAndReadAsync((native, resp), ("native-pre-join", "resp-pre-join"), token);
        await VerifyScanPagesAsync(native, token);

        using var candidate = new DynamicProcessNode("d")
        {
            RebalanceDiagnosticSlot = nodes[0].RebalanceDiagnosticSlot,
        };
        await File.WriteAllBytesAsync(Path.Join(directory, "d.pfx"), SharedClusterCertificates.GetNodePfx(candidate.NodeId), token);
        await using var joined = await candidate.JoinAsync(directory, clusterId, nodes[0], nodes.Length, token);
        var (targetGroup, targetEpoch, targetVoters) = await DynamicTopologyProbe.ReadOwnershipAsync(nodes[0].Uri, NativeKey, sourceEpoch + 1, token);
        _ = await Assert.That(targetEpoch).IsEqualTo(sourceEpoch + 1);
        _ = await Assert.That(targetGroup).IsNotEqualTo(sourceGroup);
        _ = await Assert.That(Array.IndexOf(targetVoters, candidate.NodeId)).IsGreaterThanOrEqualTo(0);
        await ReadAsync((native, resp), ("native-pre-join", "resp-pre-join"), token);
        await WriteAndReadAsync((native, resp), ("native-before-stop", "resp-before-stop"), token);

        var (primary, term) = await DynamicTopologyProbe.FindLeaderAsync(nodes[0].Uri, NativeKey, targetEpoch, null, token);
        DynamicProcessNode[] members = [.. nodes, candidate];
        var owner = FindMember(members, primary);
        _ = await Assert.That(await ReadPrimaryPortAsync(redis, nodes[0].RespUri, token)).IsEqualTo(owner.RespUri.Port);
        await DynamicProcessTests.FindProcess([.. processes, joined], primary).StopAsync(token);

        var survivor = primary == nodes[0].Uri ? nodes[1] : nodes[0];
        var (successor, successorTerm) = await DynamicTopologyProbe.FindLeaderAsync(survivor.Uri, NativeKey, targetEpoch, primary, token);
        _ = await Assert.That(successorTerm).IsGreaterThan(term);
        var replacement = FindMember(members, successor);
        _ = await Assert.That(await ReadPrimaryPortAsync(redis, survivor.RespUri, token)).IsEqualTo(replacement.RespUri.Port);
        await ReadAsync((native, resp), ("native-before-stop", "resp-before-stop"), token);
        await WriteAndReadAsync((native, resp), ("native-after-failover", "resp-after-failover"), token);
    }

    private static async Task VerifyScanPagesAsync(ICache<string> cache, CancellationToken token)
    {
        const string second = "{process4193}:scan";
        await cache.SetAsync(second, "second", cancellationToken: token);
        var firstPage = await cache.ScanAsync(1, cancellationToken: token);
        _ = await Assert.That(firstPage.Keys.Length).IsEqualTo(1);
        _ = await Assert.That(firstPage.Keys[0]).IsEqualTo(NativeKey);
        _ = await Assert.That(firstPage.NextCursor).IsNotNull();

        var next = await cache.ScanAsync(1, firstPage.NextCursor, token);
        _ = await Assert.That(next.Keys.Length).IsEqualTo(1);
        _ = await Assert.That(next.Keys[0]).IsEqualTo(second);
    }

    private static async Task<int> ReadPrimaryPortAsync(ConnectionMultiplexer redis, Uri seed, CancellationToken token)
    {
        var server = redis.GetServer(seed.Host, seed.Port);
        foreach (var range in (RedisResult[]?)await server.ExecuteAsync("CLUSTER", "SLOTS").WaitAsync(token) ?? [])
        {
            var fields = (RedisResult[]?)range;
            if (fields is { Length: >= 3 } && (int)fields[0] == 0 && (RedisResult[]?)fields[2] is { Length: >= 2 } primary)
            {
                _ = await Assert.That((int)fields[1]).IsEqualTo(0);
                return (int)primary[1];
            }
        }

        throw new InvalidOperationException("CLUSTER SLOTS did not advertise a primary for slot 0.");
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
        (ICache<string> Native, IDatabase Resp) clients, (string Native, string Resp) expected, CancellationToken token)
    {
        await clients.Native.SetAsync(NativeKey, expected.Native, cancellationToken: token);
        _ = await Assert.That(await clients.Resp.StringSetAsync(RespKey, expected.Resp).WaitAsync(token)).IsTrue();
        await ReadAsync(clients, expected, token);
    }

    private static async Task ReadAsync(
        (ICache<string> Native, IDatabase Resp) clients, (string Native, string Resp) expected, CancellationToken token)
    {
        var native = await Eventually.SucceedsAsync(
            clients.Native, static (cache, stopping) => cache.GetValueAsync(NativeKey, stopping), TimeSpan.FromSeconds(10), [], token);
        var (resp, _) = await DynamicRespHandoff.ReadWhenAvailableAsync(clients.Resp, RespKey, token);
        _ = await Assert.That((native.Found, native.Value)).IsEqualTo((true, expected.Native));
        _ = await Assert.That(resp).IsEqualTo((RedisValue)expected.Resp);
    }
}
