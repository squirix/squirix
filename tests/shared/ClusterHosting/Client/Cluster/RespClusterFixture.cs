using System;
using System.Net;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.TestKit.Hosting;
using Squirix.Server.TestKit.Networking;
using Squirix.Testing.ClusterHosting.Fixtures;
using StackExchange.Redis;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;

namespace Squirix.Testing.ClusterHosting.Cluster;

/// <summary>Exercises the Redis client facade against the routed and replicated cache.</summary>
public abstract class RespClusterFixture
{
    private protected const string CacheName = "resp";
    private protected const string KeyOwner = "nodeB";
    private protected static readonly TimeSpan Expiry = TimeSpan.FromMinutes(5);

    private protected static async Task AssertValueAndExpiryAsync(IDatabase cache, string key, RedisValue expected)
    {
        _ = await Assert.That(await cache.StringGetAsync(key)).IsEqualTo(expected);
        var ttl = await cache.KeyTimeToLiveAsync(key);
        _ = await Assert.That(ttl > TimeSpan.Zero && ttl <= Expiry).IsTrue();
    }

    private protected static Task<ConnectionMultiplexer> ConnectAsync(HostedCluster cluster, string node, RedisProtocol protocol, CancellationToken cancellationToken)
    {
        var endpoint = cluster.Cluster[node].GetRespUri()!;
        var options = new ConfigurationOptions
        {
            EndPoints = { { IPAddress.Loopback, endpoint.Port } },
            AbortOnConnectFail = true,
            Ssl = true,
            SslHost = "localhost",
            Protocol = protocol,
        };
        if (LoopbackHttp.CreateTlsOptions().RemoteCertificateValidationCallback is { } validate)
            options.CertificateValidation += validate;

        return ConnectionMultiplexer.ConnectAsync(options).WaitAsync(cancellationToken);
    }
}
