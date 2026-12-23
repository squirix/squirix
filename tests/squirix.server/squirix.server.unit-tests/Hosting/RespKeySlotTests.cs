using System;
using System.Globalization;
using System.Net.Security;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster;
using Squirix.Server.Core;
using Squirix.Server.Errors;
using Squirix.Server.Logging;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.TestKit.Replication;
using Squirix.Server.UnitTests.Support;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using TUnit.Mocks;
using TUnit.Mocks.Arguments;
using TUnit.Mocks.Generated;

namespace Squirix.Server.UnitTests.Hosting;

/// <summary>Exercises standalone slot diagnostics and validates data keys before range routing.</summary>
public sealed class RespKeySlotTests
{
    /// <summary>Matches independent Redis fixtures through both transports.</summary>
    /// <param name="key">The original key.</param>
    /// <param name="slot">The expected slot.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments("123456789", 12739)]
    [Arguments("foo", 12182)]
    [Arguments("foo{bar}zap", 5061)]
    [Arguments("foo{🦊界}zap", 9462)]
    [Arguments("foo{}{bar}", 8363)]
    [Arguments("foo{bar", 15278)]
    [Arguments("foo{first}{second}", 11149)]
    [Arguments("foo{{bar}}zap", 4015)]
    [Timeout(30_000)]
    public async Task KeySlotMatchesNativeAndResp(string key, int slot, CancellationToken cancellationToken)
    {
        _ = await Assert.That(RedisHashSlot.GetSlot(key.AsSpan())).IsEqualTo(slot);

        await using var host = await RespTestHost.StartAsync(cancellationToken);
        await using var stream = await host.ConnectAsync(cancellationToken);
        var response = string.Create(CultureInfo.InvariantCulture, $":{slot}\r\n");
        await RespCacheTests.ExchangeAsync(stream, RespTestHost.Command("CLUSTER", "KEYSLOT", key), response, cancellationToken);
    }

    /// <summary>Accepts arbitrary bytes in slot queries while refusing invalid data keys.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Timeout(30_000)]
    public async Task BinarySlotAndInvalidDataKeys(CancellationToken cancellationToken)
    {
        await using var host = await RespTestHost.StartAsync(cancellationToken);
        await using var stream = await host.ConnectAsync(cancellationToken);

        byte[] binarySlot = [.. "*3\r\n$7\r\nCLUSTER\r\n$7\r\nKEYSLOT\r\n$4\r\n{"u8, 0, 255, .. "}\r\n"u8];
        await stream.WriteAsync(binarySlot, cancellationToken);
        await CheckReplyAsync(stream, [.. ":7920\r\n"u8], cancellationToken);

        await RespCacheTests.ExchangeAsync(stream, RespTestHost.Command("CLUSTER", "KEYSLOT", string.Empty), ":0\r\n", cancellationToken);
        await RespCacheTests.ExchangeAsync(stream, RespTestHost.Command("GET", string.Empty), "-ERR invalid cache key\r\n", cancellationToken);
        await RespCacheTests.ExchangeAsync(stream, RespTestHost.Command("SET", "control\u0000", "value"), "-ERR invalid cache key\r\n", cancellationToken);

        byte[] invalidUtf8 = [.. "*3\r\n$3\r\nSET\r\n$1\r\n"u8, 255, .. "\r\n$1\r\nv\r\n"u8];
        await stream.WriteAsync(invalidUtf8, cancellationToken);
        await CheckReplyAsync(stream, [.. "-ERR invalid cache key\r\n"u8], cancellationToken);
    }

    /// <summary>GET and SET reject malformed keys before consulting the range authority.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Timeout(30_000)]
    public async Task InvalidKeysNeverReachRangeAuthority(CancellationToken cancellationToken)
    {
        var authority = IRespRangeAuthority.Mock(MockBehavior.Strict);
        _ = authority.ResolveRangeAsync(Arg.Is<string[]>(static keys => keys.Length == 1 && string.Equals(keys[0], "valid", StringComparison.Ordinal)), Arg.Any<CancellationToken>())
            .ReturnsAsync(ValueTask.FromResult<RespRangeRoute?>(null));
        await using var host = await RespTestHost.StartAsync(
            cancellationToken,
            register: services =>
            {
                _ = services.AddSingleton<IGroupLeaderTable>(new StaticLeaderTable("n1")).AddSingleton(authority.Object);
            });
        await using var stream = await host.ConnectAsync(cancellationToken);
        const string invalid = "-ERR invalid cache key\r\n";
        const string retry = "-TRYAGAIN Range transfer or election in progress\r\n";
        var empty = RespTestHost.Command("GET", string.Empty) + RespTestHost.Command("SET", string.Empty, "value");
        var control = RespTestHost.Command("GET", "control\u0000") + RespTestHost.Command("SET", "control\u0000", "value");
        await RespCacheTests.ExchangeAsync(stream, empty + control, invalid + invalid + invalid + invalid, cancellationToken);

        byte[] malformed = [.. "*2\r\n$3\r\nGET\r\n$1\r\n"u8, 255, .. "\r\n*3\r\n$3\r\nSET\r\n$1\r\n"u8, 255, .. "\r\n$1\r\nv\r\n"u8];
        await stream.WriteAsync(malformed, cancellationToken);
        await CheckReplyAsync(stream, Encoding.UTF8.GetBytes(invalid + invalid), cancellationToken);
        var controls = RespTestHost.Command("GET", "valid") + RespTestHost.Command("SET", "valid", "value");
        await RespCacheTests.ExchangeAsync(stream, controls, retry + retry, cancellationToken);
    }

    /// <summary>A routing refusal keeps the public error generic and records only the operation and failure classification.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task UnavailableReportsRoutingCause(CancellationToken cancellationToken)
    {
        const string key = "private{bar}";
        var log = new EventRecordingLogger();
        var authority = IRespRangeAuthority.Mock(MockBehavior.Strict);
        _ = authority.ResolveRangeAsync(Arg.Is<string[]>(static keys => keys.Length == 1 && string.Equals(keys[0], key, StringComparison.Ordinal)), Arg.Any<CancellationToken>())
            .ReturnsAsync(ValueTask.FromException<RespRangeRoute?>(StaleOwnerFailure.Create("next", "previous", 3)));
        await using var host = await RespTestHost.StartAsync(
            cancellationToken,
            register: services =>
            {
                _ = services.AddSingleton<IGroupLeaderTable>(new StaticLeaderTable("n1")).AddSingleton(authority.Object);
                _ = services.AddSingleton<IServerLoggerFactory>(new FixedLoggerFactory(log));
            });
        await using var stream = await host.ConnectAsync(cancellationToken);
        await RespCacheTests.ExchangeAsync(stream, RespTestHost.Command("GET", key), "-ERR cache operation unavailable\r\n", cancellationToken);
        _ = await Assert.That(log.FindMessage(5013)).IsEqualTo(
            "RESP cache operation unavailable operation=GetValue path=exception status=FailedPrecondition reason=stale-owner");
    }

    /// <summary>Rejects an unpaired surrogate code unit in a native key.</summary>
    /// <param name="codeUnit">The unpaired surrogate.</param>
    [Test]
    [Arguments(0xD800)]
    [Arguments(0xDC00)]
    public async Task NativeDataKeyRejectsUnpairedSurrogate(int codeUnit)
    {
        _ = await Assert.That(CacheKeyValidator.TryValidate("key" + Convert.ToChar(codeUnit), out var error)).IsFalse();
        _ = await Assert.That(error).IsEqualTo(ServerKeyValidationError.InvalidEncoding);
    }

    private static async Task CheckReplyAsync(SslStream stream, byte[] expected, CancellationToken cancellationToken)
    {
        var actual = new byte[expected.Length];
        await stream.ReadExactlyAsync(actual, cancellationToken);
        _ = await Assert.That(actual.AsSpan().SequenceEqual(expected)).IsTrue();
    }
}
