using System;
using System.IO.Pipelines;
using System.Net;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Adapters.Authentication;
using Squirix.Server.Adapters.Requests;

namespace Squirix.Server.Networking.Binary;

/// <summary>Peer addresses, authenticated identity and shutdown signals of a public binary session.</summary>
internal sealed class SessionConnection : IClientConnection, IDisposable
{
    private readonly CancellationTokenSource _closed;
    private readonly CancellationTokenSource _draining;

    internal SessionConnection(string connectionId, IDuplexPipe transport, IPEndPoint? local, IPEndPoint? remote, CancellationToken graceful, CancellationToken abort)
    {
        Transport = transport;
        LocalEndPoint = local;
        RemoteEndPoint = remote;
        ConnectionId = connectionId;
        _closed = CancellationTokenSource.CreateLinkedTokenSource(abort);
        _draining = CancellationTokenSource.CreateLinkedTokenSource(graceful);
    }

    public string ConnectionId { get; }

    public IPEndPoint? LocalEndPoint { get; }

    public IPEndPoint? RemoteEndPoint { get; }

    internal CancellationToken CloseRequested => _draining.Token;

    internal CancellationToken ConnectionClosed => _closed.Token;

    internal AuthenticatedConnection? Identity { get; set; }

    internal bool IsEncrypted { get; init; }

    internal WireNameCache Names { get; } = new();

    internal bool SupportsExtendedFrames { get; set; }

    internal IDuplexPipe Transport { get; }

    public void Dispose()
    {
        _draining.Dispose();
        _closed.Dispose();
    }

#pragma warning disable MA0045 // Signal the reader synchronously before returning to the caller.
    public void RequestClose() => _draining.Cancel();
#pragma warning restore MA0045

    // The pump observes cancellation before returning from its synchronous abort callback.
#pragma warning disable MA0045
    internal void Abort() => _closed.Cancel();
#pragma warning restore MA0045

    internal async ValueTask CompleteTransportAsync()
    {
        try
        {
            await Transport.Input.CompleteAsync().ConfigureAwait(false);
        }
        finally
        {
            // StreamPipeWriter flushes retained bytes on normal completion. An aborted session must discard them.
            var error = _closed.IsCancellationRequested ? new OperationCanceledException(ConnectionClosed) : null;
            await Transport.Output.CompleteAsync(error).ConfigureAwait(false);
        }
    }
}
