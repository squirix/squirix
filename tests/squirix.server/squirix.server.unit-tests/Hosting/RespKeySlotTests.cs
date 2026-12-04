using System;
using System.Globalization;
using System.Net.Security;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Core;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Hosting;

/// <summary>Exercises the Redis slot contract for native text and RESP bytes.</summary>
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
