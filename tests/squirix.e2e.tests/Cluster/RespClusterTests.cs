using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.TestKit.Hosting;
using Squirix.Testing.ClusterHosting.Cluster;
using Squirix.Testing.ClusterHosting.Fixtures;
using StackExchange.Redis;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.E2ETests.Cluster;

/// <summary>Checks routed RESP commands when the owner has no RESP listener.</summary>
public sealed class RespClusterTests : RespClusterFixture
{
    /// <summary>Routes basic commands and conditional writes when only the ingress node exposes RESP.</summary>
    /// <param name="protocol">The negotiated protocol.</param>
    /// <param name="replicas">The number of copies of each key.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments(RedisProtocol.Resp2, 1)]
    [Arguments(RedisProtocol.Resp2, 3)]
    [Arguments(RedisProtocol.Resp3, 3)]
    [Timeout(60_000)]
    public async Task RoutesRespCommandsToOwnerWithoutListener(RedisProtocol protocol, int replicas, CancellationToken cancellationToken)
    {
        const string ingress = "nodeA";
        var options = new MultiNodeStartOptions
        {
            ReplicaCount = replicas,
            EnableRespOnNode = static node => string.Equals(node, ingress, StringComparison.Ordinal),
        };
        await using var cluster = await HostedCluster.StartThreeNodeAsync(nameof(RoutesRespCommandsToOwnerWithoutListener), options, true, cancellationToken);
        _ = await Assert.That(cluster.Cluster[KeyOwner].GetRespUri()).IsNull();
        var key = KeyOwnerHelper.ThreeNode.FindKeyOwnedBy(CacheName, KeyOwner, "resp-routed");
        await using var connection = await ConnectAsync(cluster, ingress, protocol, cancellationToken);
        var cache = connection.GetDatabase();

        _ = await Assert.That(await cache.StringSetAsync(key, "missing", when: When.Exists)).IsFalse();
        _ = await Assert.That((await cache.StringGetAsync(key)).IsNull).IsTrue();
        _ = await Assert.That(await cache.StringSetAsync(key, "first")).IsTrue();
        _ = await Assert.That(await cache.StringSetAsync(key, "ignored", when: When.NotExists)).IsFalse();
        _ = await Assert.That(await cache.StringSetAsync(key, "replacement", Expiry, When.Exists)).IsTrue();
        await AssertValueAndExpiryAsync(cache, key, "replacement");

        var owner = await cluster.GetCacheAsync<byte[]>(CacheName, KeyOwner, cancellationToken);
        var entry = await owner.GetValueAsync(key, cancellationToken);
        _ = await Assert.That(entry.Found).IsTrue();
        _ = await Assert.That(entry.Value.AsSpan().SequenceEqual("replacement"u8)).IsTrue();
        _ = await Assert.That(await cache.StringSetAsync(key, "persistent", when: When.Exists)).IsTrue();
        _ = await Assert.That(await cache.KeyTimeToLiveAsync(key)).IsNull();
        _ = await Assert.That(await cache.KeyExpireAsync(key, Expiry)).IsTrue();
        _ = await Assert.That(await cache.KeyPersistAsync(key)).IsTrue();
        _ = await Assert.That(await cache.KeyTimeToLiveAsync(key)).IsNull();
        _ = await Assert.That(await cache.KeyDeleteAsync(key)).IsTrue();
        _ = await Assert.That(await cache.KeyDeleteAsync(key)).IsFalse();
        _ = await Assert.That(await cache.KeyExistsAsync(key)).IsFalse();
        _ = await Assert.That(await cache.StringSetAsync(key, "new", when: When.NotExists)).IsTrue();
    }
}
