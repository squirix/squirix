using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Net.Security;
using System.Net.Sockets;
using System.Runtime.ExceptionServices;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Threading;
using Squirix.Transport.Wire;

namespace Squirix.Server.Networking.Scurry;

internal sealed partial class NativePeerClient
{
    private sealed class PeerLane : IDisposable
    {
        internal PeerLane(int capacity)
        {
            Capacity = new AsyncSemaphore(capacity);
        }

        internal AsyncSemaphore Capacity { get; }

        internal PeerSession? Session { get; set; }

        internal AsyncSemaphore Writer { get; } = new(1);

        public void Dispose()
        {
            Capacity.Dispose();
            Writer.Dispose();
            Session?.Close(new ObjectDisposedException(nameof(NativePeerClient)));
        }
    }

    private sealed class PeerSession : SslStream
    {
#pragma warning disable CA2213 // The client owns the lane across successive TLS sessions.
        private readonly PeerLane _lane;
#pragma warning restore CA2213
        private readonly Dictionary<long, PendingCall> _pending = [];
        private readonly Lock _sync;
        private bool _closed;
        private long _id;
        private long _lastRequest = Stopwatch.GetTimestamp();

        internal PeerSession(Stream network, PeerLane lane, Lock sync)
            : base(network)
        {
            _lane = lane;
            _sync = sync;
        }

        /// <summary>Gets a value indicating whether the writer may reuse this connection while holding the session lock.</summary>
        internal bool CanReuse
        {
            get
            {
                if (_pending.Count != 0)
                    return true;
                try
                {
                    return Stopwatch.GetElapsedTime(_lastRequest) < PeerFrames.IdleTimeout / 2 && InnerStream is NetworkStream network &&
                           !network.Socket.Poll(0, SelectMode.SelectRead);
                }
                catch (Exception error) when (error is SocketException or ObjectDisposedException)
                {
                    return false;
                }
            }
        }

        internal void Close(Exception error)
        {
            lock (_sync)
            {
                if (_closed)
                    return;
                _closed = true;
                _lane.Session = null;
                foreach (var call in _pending.Values)
                {
                    call.Completion.SetResult(error);
                    _lane.Capacity.Release();
                }

                _pending.Clear();
                Dispose();
            }
        }

        internal void Expire()
        {
            if (_pending.Count == 0)
            {
                if (!CanReuse)
                    Close(new IOException("The idle peer connection expired."));
                return;
            }

            foreach (var call in _pending.Values)
            {
                if (call.IsExpired)
                {
                    Close(new IOException("The peer did not complete an abandoned request."));
                    return;
                }
            }
        }

        internal long Register(PendingCall call)
        {
            lock (_sync)
            {
                if (_closed)
                    throw new IOException("The peer connection closed before sending the request.");
                _lastRequest = Stopwatch.GetTimestamp();
                var id = checked(++_id);
                _pending.Add(id, call);
                return id;
            }
        }

        internal void RevokeAdmission(PendingCall call)
        {
            // RESP delegation watches the connection for cancellation. Never close a successor's session.
            lock (_sync)
            {
                if (!call.Completion.Task.IsCompleted)
                    Close(new IOException("The forwarding client disconnected."));
            }
        }

        internal void StartReader() => _ = ReadRepliesAsync();

        private async Task ReadRepliesAsync()
        {
            var header = new byte[PeerFrames.ReplyBytes].AsMemory();
            try
            {
                while (true)
                {
                    await ReadExactlyAsync(header, CancellationToken.None).ConfigureAwait(false);
                    var id = PeerFrames.ReadReplyId(header.Span);
                    PendingCall call;
                    lock (_sync)
                    {
                        if (!_pending.TryGetValue(id, out call!))
                            throw new InvalidDataException("Unknown peer response identifier.");
                    }

                    var dimensions = await ReplyReader.ReadDimensionsAsync(this, header, CancellationToken.None).ConfigureAwait(false);
                    var error = await call.ReadAsync(this, header, dimensions).ConfigureAwait(false);
                    lock (_sync)
                    {
                        if (_closed)
                            return;
                        _ = _pending.Remove(id);
                        call.Completion.SetResult(error);
                        _lane.Capacity.Release();
                    }
                }
            }
            catch (Exception error)
            {
                Close(
                    error switch
                    {
                        InvalidDataException malformed => new ServerCallException(FrameStatus.DataLoss, "Malformed peer response identifier.", malformed),
                        ServerCallException => error,
                        _ => new IOException("The peer response stream closed.", error),
                    });
            }
        }
    }

    private abstract class PendingCall
    {
        private long _abandoned;

        internal TaskCompletionSource<Exception?> Completion { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal bool IsExpired
        {
            get
            {
                var since = Volatile.Read(ref _abandoned);
                return since != 0 && Stopwatch.GetElapsedTime(since) >= RpcAttemptTimeout.OperationDeadline;
            }
        }

        internal abstract Task<Exception?> ReadAsync(Stream stream, Memory<byte> header, (int Status, int Size) dimensions);

        protected void Abandon() => Volatile.Write(ref _abandoned, Stopwatch.GetTimestamp());
    }

    private sealed class PendingCall<T> : PendingCall
        where T : WireMessage
    {
        private readonly WireParser<T> _parser;

        internal PendingCall(WireParser<T> parser)
        {
            _parser = parser;
        }

        private T? Result { get; set; }

        internal override async Task<Exception?> ReadAsync(Stream stream, Memory<byte> header, (int Status, int Size) dimensions)
        {
            try
            {
                Result = await ReplyReader.ReadBodyAsync(stream, _parser, header, dimensions, CancellationToken.None).ConfigureAwait(false);
                return null;
            }
            catch (ServerCallException error)
            {
                return error;
            }
        }

        internal async Task<T> WaitAsync(PeerSession? delegated, CancellationToken token)
        {
            try
            {
                var error = await Completion.Task.WaitAsync(token).ConfigureAwait(false);
                if (error != null)
                    ExceptionDispatchInfo.Throw(error);
                return Result!;
            }
            catch (OperationCanceledException) when (token.IsCancellationRequested)
            {
                delegated?.RevokeAdmission(this);
                Abandon();
                throw;
            }
        }
    }
}
