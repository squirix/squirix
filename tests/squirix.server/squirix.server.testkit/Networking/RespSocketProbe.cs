using System;
using System.Globalization;
using System.IO;
using System.Net.Security;
using System.Net.Sockets;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

namespace Squirix.Server.TestKit.Networking;

/// <summary>Keeps one real RESP connection open to observe raw redirect and ASKING behavior.</summary>
internal sealed class RespSocketProbe : IAsyncDisposable
{
    private readonly StreamReader _reply;
    private readonly TcpClient _socket;
    private readonly SslStream _stream;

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

    internal static async Task<RespSocketProbe> ConnectAsync(Uri endpoint, CancellationToken token, SslClientAuthenticationOptions? tls = null)
    {
        var socket = new TcpClient { NoDelay = true };
        SslStream? stream = null;
        try
        {
            await socket.ConnectAsync(endpoint.IdnHost, endpoint.Port, token);
            stream = new SslStream(socket.GetStream(), false);
            tls ??= LoopbackHttp.CreateTlsOptions();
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

    internal Task<string?> SendAsync(CancellationToken token, params ReadOnlySpan<string> parts)
    {
        var command = new StringBuilder();
        AppendCommand(command, parts);
        return SendCommandAsync(command, token);
    }

    internal async Task<string?[]> SendPipelineAsync(string[][] commands, CancellationToken token)
    {
        var batch = new StringBuilder();
        foreach (var command in commands)
            AppendCommand(batch, command);

        await _stream.WriteAsync(Encoding.UTF8.GetBytes(batch.ToString()), token);
        var replies = new string?[commands.Length];
        for (var i = 0; i < replies.Length; i++)
            replies[i] = await ReadReplyAsync(token);

        return replies;
    }

    private static void AppendCommand(StringBuilder destination, ReadOnlySpan<string> parts)
    {
        _ = destination.Append(CultureInfo.InvariantCulture, $"*{parts.Length}\r\n");
        foreach (var part in parts)
            _ = destination.Append('$').Append(CultureInfo.InvariantCulture, $"{Encoding.UTF8.GetByteCount(part)}\r\n{part}\r\n");
    }

    private async Task<string?> SendCommandAsync(StringBuilder command, CancellationToken token)
    {
        await _stream.WriteAsync(Encoding.UTF8.GetBytes(command.ToString()), token);
        return await ReadReplyAsync(token);
    }

    private async Task<string?> ReadReplyAsync(CancellationToken token)
    {
        var line = await _reply.ReadLineAsync(token);
        return line is { Length: > 0 } && line[0] == '$' && !string.Equals(line, "$-1", StringComparison.Ordinal) ? await _reply.ReadLineAsync(token) : line;
    }
}
