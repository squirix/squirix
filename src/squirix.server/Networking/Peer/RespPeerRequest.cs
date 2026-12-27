using System;
using System.IO;
using System.Net.Security;
using System.Security.Authentication;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Runtime.Contracts;

namespace Squirix.Server.Networking.Peer;

/// <summary>Links delegated admission to the lifetime of the ingress connection.</summary>
internal static class RespPeerRequest
{
    internal static async Task<RespForwardReply?> ExecuteAsync(
        SslStream stream,
        string peer,
        RespForwardFrame frame,
        RespPeerDispatch dispatch,
        Memory<byte> probe,
        CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        using var request = CancellationTokenSource.CreateLinkedTokenSource(token);
        using var stop = new CancellationTokenSource();
        return await DispatchAsync((stream, probe), peer, frame, dispatch, request, stop, token).ConfigureAwait(false);
    }

    private static async ValueTask<RespForwardReply?> DispatchAsync(
        (SslStream Stream, Memory<byte> Probe) connection,
        string peer,
        RespForwardFrame frame,
        RespPeerDispatch dispatch,
        CancellationTokenSource request,
        CancellationTokenSource stop,
        CancellationToken token)
    {
        var watcher = WatchAsync(connection.Stream, connection.Probe[..1], request, stop.Token);
        RespForwardReply reply;
        try
        {
            request.Token.ThrowIfCancellationRequested();
            reply = await dispatch(peer, frame, request.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (request.IsCancellationRequested && !token.IsCancellationRequested)
        {
            return null;
        }
        finally
        {
            // A pooled peer cannot issue the next request until we write this reply. Stop and
            // join the sole reader first, including on an authorization or dispatch exception.
            await stop.CancelAsync().ConfigureAwait(false);
            await watcher.ConfigureAwait(false);
        }

        return request.IsCancellationRequested ? null : reply;
    }

    private static async Task WatchAsync(SslStream stream, Memory<byte> probe, CancellationTokenSource request, CancellationToken stop)
    {
        try
        {
            // One outstanding exchange per peer stream. EOF means disconnect and any byte
            // before the reply violates framing. In both cases retire the stream.
            _ = await stream.ReadAsync(probe, stop).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (stop.IsCancellationRequested)
        {
            return;
        }
        catch (Exception error) when (error is IOException or ObjectDisposedException or AuthenticationException)
        {
            // A failed TLS read has the same lifetime semantics as EOF.
        }

        await request.CancelAsync().ConfigureAwait(false);
    }
}
