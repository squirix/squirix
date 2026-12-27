using System;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.TestKit;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Hosting;

/// <summary>Range ingress exposes local RESP session metadata without Redis ownership or routing commands.</summary>
public sealed class RespRangeMetadataTests
{
    private const string Cluster = "# Cluster\r\ncluster_enabled:0\r\n";
    private const string NoAuth = "-NOAUTH Authentication required.\r\n";
    private const string Refused = "-ERR Redis Cluster discovery is unavailable for range routing\r\n";
    private const string Replication = "# Replication\r\n";
    private const string Server = "# Server\r\nredis_mode:standalone\r\n";
    private const string WrongPass = "-WRONGPASS invalid username-password pair\r\n";

    /// <summary>Refusals require credentials. Failed negotiation cannot switch protocol, principal or client name.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Timeout(30_000)]
    public async Task AuthenticatedSessionRetainsNegotiation(CancellationToken token)
    {
        var credentials = TestJwtHelper.CreateRandomCredentials();
        var password = TestJwtHelper.CreateBearerToken(credentials);
        await using var host = await RespTestHost.StartAsync(token, jwt: credentials, register: RegisterRange);
        await using var stream = await host.ConnectAsync(token);
        var commands = RespTestHost.Command("ASKING") + RespTestHost.Command("CLUSTER", "KEYSLOT", "key") + RespTestHost.Command("AUTH", "other", password) +
                       RespTestHost.Command("HELLO", "2") + RespTestHost.Command("HELLO", "3", "AUTH", "default", password, "SETNAME", "first") +
                       RespTestHost.Command("HELLO", "2", "SETNAME", "other", "AUTH", "default", "invalid") +
                       RespTestHost.Command("HELLO", "2", "SETNAME", "other", "SETNAME", "later") +
                       RespTestHost.Command("HELLO", "2", "AUTH", "default", password, "AUTH", "default", password) + RespTestHost.Command("HELLO") +
                       RespTestHost.Command("CLIENT", "GETNAME") + RespTestHost.Command("ASKING") + RespTestHost.Command("CLUSTER", "SLOTS") + RespTestHost.Command("PING");
        var expected = NoAuth + NoAuth + WrongPass + NoAuth + Hello(3) + WrongPass + "-ERR syntax error\r\n-ERR syntax error\r\n" + Hello(3) + Bulk("first") + Refused + Refused +
                       "+PONG\r\n";
        await RespExchange.ExchangeAsync(stream, commands, expected, token);
    }

    /// <summary>Both protocol versions report only local capabilities and leave later pipeline items intact.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Timeout(30_000)]
    public async Task RejectsDiscoveryInBothRespVersions(CancellationToken token)
    {
        await using var host = await RespTestHost.StartAsync(token, register: RegisterRange);
        await using var stream = await host.ConnectAsync(token);
        var invalid = RespTestHost.Command("ASKING", "unexpected") + RespTestHost.Command("CLUSTER") + RespTestHost.Command("CLUSTER", "SLOTS", "unexpected") +
                      RespTestHost.Command("PING");
        foreach (var protocol in new[] { 2, 3 })
        {
            var commands = Commands(protocol);
            var expected = Hello(protocol) + Bulk(Server + "\r\n" + Replication + "\r\n" + Cluster) + Bulk(Server) + Bulk(Replication) + Bulk(Cluster) + Bulk(string.Empty) +
                           Refused + Refused + Refused + Refused + Refused + Refused + (protocol == 3 ? "_\r\n" : "$-1\r\n") + "+PONG\r\n";
            await RespExchange.ExchangeAsync(stream, commands, expected, token);
            await RespExchange.ExchangeAsync(stream, invalid, Refused + Refused + Refused + "+PONG\r\n", token);
        }

        return;

        static string Commands(int protocol)
        {
            return RespTestHost.Command("hElLo", protocol.ToString(CultureInfo.InvariantCulture)) + RespTestHost.Command("INFO") + RespTestHost.Command("INFO", "server") +
                   RespTestHost.Command("INFO", "replication") + RespTestHost.Command("INFO", "cluster") + RespTestHost.Command("INFO", "unknown") +
                   RespTestHost.Command("cLuStEr", "kEySlOt", "one{shared}") + RespTestHost.Command("CLUSTER", "SLOTS") + RespTestHost.Command("CLUSTER", "SHARDS") +
                   RespTestHost.Command("CLUSTER", "NODES") + RespTestHost.Command("CLUSTER", "INFO") + RespTestHost.Command("aSkInG") + RespTestHost.Command("CLIENT", "GETNAME") +
                   RespTestHost.Command("PING");
        }
    }

    /// <summary>Only standalone supports the diagnostic byte calculation. It cannot acquire an ASKING permission.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Timeout(30_000)]
    public async Task StandaloneRetainsOnlyKeySlotDiagnostic(CancellationToken token)
    {
        await using var host = await RespTestHost.StartAsync(token);
        await using var stream = await host.ConnectAsync(token);
        var commands = RespTestHost.Command("CLUSTER", "KEYSLOT", "foo") + RespTestHost.Command("CLUSTER", "SLOTS") + RespTestHost.Command("CLUSTER", "SHARDS") +
                       RespTestHost.Command("CLUSTER", "NODES") + RespTestHost.Command("CLUSTER", "INFO") + RespTestHost.Command("ASKING") + RespTestHost.Command("PING");
        const string unknown = "-ERR unknown command\r\n";
        await RespExchange.ExchangeAsync(stream, commands, ":12182\r\n" + unknown + unknown + unknown + unknown + unknown + "+PONG\r\n", token);
    }

    private static string Bulk(string value) => string.Create(CultureInfo.InvariantCulture, $"${value.Length}\r\n{value}\r\n");

    private static string Hello(int protocol)
    {
        var fields = protocol == 3 ? "%6\r\n" : "*12\r\n";
        var number = protocol == 3 ? ":3\r\n" : ":2\r\n";
        return fields + Bulk("server") + Bulk("squirix") + Bulk("version") + Bulk(BuildMetadata.InformationalVersion) + Bulk("proto") + number + Bulk("id") + ":1\r\n" +
               Bulk("mode") + Bulk("standalone") + Bulk("modules") + "*0\r\n";
    }

    private static void RegisterRange(TestServiceCollection services) => _ = services.AddSingleton<IClusterTopologyDiscovery>(new RangeDiscovery());

    private sealed class RangeDiscovery : IClusterTopologyDiscovery
    {
        public Task<ClusterTopologyResponse?> ReadAsync(CancellationToken cancellationToken) =>
            throw new InvalidOperationException("RESP session commands must not fetch a range map.");
    }
}
