using System;
using System.Globalization;
using System.IO;
using System.Net.Security;
using System.Net.Sockets;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.TestKit.Networking;

namespace Squirix.Server.IntegrationTests.Support;

/// <summary>Keeps one real RESP connection open to observe raw redirect and ASKING behavior.</summary>
internal sealed class RespSocketProbe : IAsyncDisposable
{
    private readonly TcpClient _socket;
    private readonly SslStream _stream;
    private readonly StreamReader _reply;

    private RespSocketProbe(TcpClient socket, SslStream stream)
    {
        _socket = socket;
        _stream = stream;
        _reply = new StreamReader(stream, Encoding.UTF8, false, leaveOpen: true);
    }

    public async ValueTask DisposeAsync()
    {
        _reply.Dispose();
        await _stream.DisposeAsync();
        _socket.Dispose();
    }

    internal static async Task<RespSocketProbe> ConnectAsync(Uri endpoint, CancellationToken token)
    {
        var socket = new TcpClient { NoDelay = true };
        SslStream? stream = null;
        try
        {
            await socket.ConnectAsync(endpoint.IdnHost, endpoint.Port, token);
            stream = new SslStream(socket.GetStream(), false);
            var tls = LoopbackHttp.CreateTlsOptions();
            tls.TargetHost = endpoint.IdnHost;
            await stream.AuthenticateAsClientAsync(tls, token);
            return new RespSocketProbe(socket, stream);
        }
        catch
        {
            if (stream != null)
                await stream.DisposeAsync();

            socket.Dispose();
            throw;
        }
    }

    internal async Task<string?> SendAsync(CancellationToken token, params string[] parts)
    {
        var command = new StringBuilder();
        _ = command.Append(CultureInfo.InvariantCulture, $"*{parts.Length}\r\n");
        foreach (var part in parts)
            _ = command.Append('$').Append(CultureInfo.InvariantCulture, $"{Encoding.UTF8.GetByteCount(part)}\r\n{part}\r\n");

        await _stream.WriteAsync(Encoding.UTF8.GetBytes(command.ToString()), token);
        var line = await _reply.ReadLineAsync(token);
        return line is { Length: > 0 } && line[0] == '$' && !string.Equals(line, "$-1", StringComparison.Ordinal) ? await _reply.ReadLineAsync(token) : line;
    }
}
