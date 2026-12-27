using System.Net.Security;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;

namespace Squirix.Server.UnitTests.Hosting;

internal static class RespExchange
{
    internal static async Task ExchangeAsync(SslStream stream, string commands, string expected, CancellationToken cancellationToken)
    {
        await stream.WriteAsync(Encoding.UTF8.GetBytes(commands), cancellationToken);
        await ReadReplyAsync(stream, expected, cancellationToken);
    }

    internal static async Task ReadReplyAsync(SslStream stream, string expected, CancellationToken cancellationToken)
    {
        var bytes = new byte[Encoding.UTF8.GetByteCount(expected)];
        await stream.ReadExactlyAsync(bytes, cancellationToken);
        _ = await Assert.That(Encoding.UTF8.GetString(bytes)).IsEqualTo(expected);
    }
}
