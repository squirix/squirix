using System;
using System.Buffers;
using System.IO;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Authentication;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using System.Threading.Tasks.Sources;
using Squirix.Networking.Scurry;
using Squirix.Transport;
using Squirix.Transport.Wire;

namespace Squirix.Internal.Cluster.Transport;

internal sealed class BinaryCacheClient : IAsyncDisposable
{
    private readonly Channel<bool> _connect = Channel.CreateBounded<bool>(1);
    private readonly Uri _endpoint;
    private readonly SessionIdentity? _identity;
    private readonly Func<BinaryOperation, WireMessage, IWireParser, BinaryCallOptions, Task<WireMessage>>? _invoke;
    private readonly SslClientAuthenticationOptions? _tlsOptions;
    private readonly Func<CancellationToken, ValueTask<string>>? _tokenProvider;
    private Connection? _connection;
    private int _disposed;

    internal BinaryCacheClient(
        Uri endpoint,
        Func<CancellationToken, ValueTask<string>>? tokenProvider,
        SslClientAuthenticationOptions? tlsOptions,
        Func<BinaryOperation, WireMessage, IWireParser, BinaryCallOptions, Task<WireMessage>>? invoke = null,
        SessionIdentity? identity = null)
    {
        _endpoint = endpoint;
        _identity = identity;
        _tokenProvider = tokenProvider;
        _tlsOptions = tlsOptions;
        _invoke = invoke;
        _ = _connect.Writer.TryWrite(true);
    }

    internal string Authority => _endpoint.Authority;

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
            return;

        _ = await _connect.Reader.ReadAsync().ConfigureAwait(false);
        try
        {
            if (_connection != null)
                await _connection.DisposeAsync().ConfigureAwait(false);
        }
        finally
        {
            _ = _connect.Writer.TryWrite(true);
        }
    }

    internal static void ValidateEndpoint(Uri uri)
    {
        ArgumentNullException.ThrowIfNull(uri);
        if (!uri.IsAbsoluteUri || uri.Scheme is not ("https" or "tcp") || uri.Port < 1)
            throw new ArgumentException("Squirix transport requires absolute TCP or HTTPS endpoints with a port.", nameof(uri));
    }

    internal ValueTask<TryAddAsyncResponse> AddEntryIfMissingAsync(TryAddEntryAsyncRequest request, in BinaryCallOptions options) =>
        CallAsync(BinaryOperation.TryAddEntry, request, TryAddAsyncResponse.Parser, in options);

    internal ValueTask<T> CallAsync<T>(BinaryOperation operation, WireMessage request, WireParser<T> parser, in BinaryCallOptions options)
        where T : WireMessage
    {
        return Volatile.Read(ref _disposed) == 0 && _invoke == null && Volatile.Read(ref _connection) is { IsAvailable: true } ready
            ? ready.SubmitOperationAsync(operation, request, parser, in options)
            : ConnectAndCallAsync(operation, request, parser, options);
    }

    internal async Task ConnectAsync(CancellationToken cancellationToken)
    {
        try
        {
            _ = await GetConnectionAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception error) when (error is AuthenticationException or ConnectionRejectedException)
        {
            throw new SquirixTransportException(new CallStatus(CacheTransportStatusCode.Unauthenticated, error.Message, error));
        }
        catch (Exception error) when (error is IOException or SocketException)
        {
            throw new SquirixTransportException(new CallStatus(CacheTransportStatusCode.Unavailable, "Connection failed.", error));
        }
    }

    internal ValueTask<GetDistributedAsyncResponse> GetDistributedAsync(GetDistributedAsyncRequest request, in BinaryCallOptions options) => CallAsync(
        BinaryOperation.GetDistributed,
        request,
        GetDistributedAsyncResponse.Parser,
        in options);

    internal ValueTask<GetEntryAsyncResponse> GetEntryAsync(GetEntryAsyncRequest request, in BinaryCallOptions options) =>
        CallAsync(BinaryOperation.GetEntry, request, GetEntryAsyncResponse.Parser, in options);

    internal ValueTask<GetExpirationAsyncResponse> GetExpirationAsync(GetExpirationAsyncRequest request, in BinaryCallOptions options) => CallAsync(
        BinaryOperation.GetExpiration,
        request,
        GetExpirationAsyncResponse.Parser,
        in options);

    internal ValueTask<GetOrAddAsyncResponse> GetOrAddAsync(GetOrAddAsyncRequest request, in BinaryCallOptions options) =>
        CallAsync(BinaryOperation.GetOrAdd, request, GetOrAddAsyncResponse.Parser, in options);

    internal ValueTask<GetValueAsyncResponse> GetValueAsync(GetValueAsyncRequest request, in BinaryCallOptions options) =>
        CallAsync(BinaryOperation.GetValue, request, GetValueAsyncResponse.Parser, in options);

    internal ValueTask<RefreshDistributedAsyncResponse> RefreshDistributedAsync(RefreshDistributedAsyncRequest request, in BinaryCallOptions options) => CallAsync(
        BinaryOperation.RefreshDistributed,
        request,
        RefreshDistributedAsyncResponse.Parser,
        in options);

    internal ValueTask<RemoveAsyncResponse> RemoveAsync(RemoveAsyncRequest request, in BinaryCallOptions options) =>
        CallAsync(BinaryOperation.Remove, request, RemoveAsyncResponse.Parser, in options);

    internal ValueTask<RemoveExpirationAsyncResponse> RemoveExpirationAsync(RemoveExpirationAsyncRequest request, in BinaryCallOptions options) => CallAsync(
        BinaryOperation.RemoveExpiration,
        request,
        RemoveExpirationAsyncResponse.Parser,
        in options);

    internal ValueTask<SetAsyncResponse> SetDistributedAsync(SetDistributedAsyncRequest request, in BinaryCallOptions options) =>
        CallAsync(BinaryOperation.SetDistributed, request, SetAsyncResponse.Parser, in options);

    internal ValueTask<SetAsyncResponse> SetEntryAsync(SetEntryAsyncRequest request, in BinaryCallOptions options) =>
        CallAsync(BinaryOperation.SetEntry, request, SetAsyncResponse.Parser, in options);

    internal ValueTask<TouchAsyncResponse> TouchAsync(TouchAsyncRequest request, in BinaryCallOptions options) =>
        CallAsync(BinaryOperation.Touch, request, TouchAsyncResponse.Parser, in options);

    internal ValueTask<UpdateAsyncResponse> UpdateAsync(UpdateAsyncRequest request, in BinaryCallOptions options) =>
        CallAsync(BinaryOperation.Update, request, UpdateAsyncResponse.Parser, in options);

    private static T ThrowUnexpectedResponse<T>() => throw new InvalidDataException("Unexpected cache response type.");

    private async ValueTask<T> ConnectAndCallAsync<T>(BinaryOperation operation, WireMessage request, WireParser<T> parser, BinaryCallOptions options)
        where T : WireMessage
    {
        using var deadline = BinaryCallAlarm.Materialize(in options);
        if (deadline != null)
            options = options with { Expires = 0, CancellationToken = deadline.Token };
        if (_invoke != null)
        {
            _ = BinaryClientProtocol.PrepareMutationIdentity(request, true);
            var response = await _invoke(operation, request, parser, options).ConfigureAwait(false);
            return response as T ?? ThrowUnexpectedResponse<T>();
        }

        Connection? connection = null;
        try
        {
            connection = await GetConnectionAsync(options.CancellationToken).ConfigureAwait(false);
            return await connection.SubmitOperationAsync(operation, request, parser, in options).ConfigureAwait(false);
        }
        catch (Exception error) when (error is AuthenticationException or ConnectionRejectedException)
        {
            throw new SquirixTransportException(new CallStatus(CacheTransportStatusCode.Unauthenticated, error.Message, error));
        }
        catch (OperationCanceledException error) when (connection == null && !options.CallerToken.IsCancellationRequested)
        {
            throw new SquirixTransportException(new CallStatus(CacheTransportStatusCode.Unavailable, "Unable to establish the binary connection within the attempt budget.", error))
            {
                FailedBeforeSubmission = true,
                ConnectAttemptTimedOut = deadline?.IsCancellationRequested == true,
            };
        }
        catch (Exception error) when (error is IOException or SocketException or InvalidDataException)
        {
            connection?.Abort();
            throw new SquirixTransportException(new CallStatus(CacheTransportStatusCode.Unavailable, "Binary connection closed.", error))
            {
                FailedBeforeSubmission = connection == null,
            };
        }
    }

    private async ValueTask<Connection> GetConnectionAsync(CancellationToken token)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        if (Volatile.Read(ref _connection) is { IsAvailable: true } existing)
            return existing;

        _ = await _connect.Reader.ReadAsync(token).ConfigureAwait(false);
        try
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            if (_connection is { IsAvailable: true } current)
                return current;
            if (_connection != null)
            {
                await _connection.DisposeAsync().ConfigureAwait(false);
                Volatile.Write(ref _connection, null);
            }

            var connected = await Connection.ConnectAsync(_endpoint, _tokenProvider, _tlsOptions, _identity, token).ConfigureAwait(false);
            Volatile.Write(ref _connection, connected);
            return connected;
        }
        finally
        {
            _ = _connect.Writer.TryWrite(true);
        }
    }

    private sealed class Connection : IAsyncDisposable
    {
        private const int PendingCapacity = BinaryRequestSlots.Capacity;
        private readonly BinaryCallAlarm _alarm;

        /// <summary>Every published request owns a correlation slot until its reply arrives.</summary>
        private readonly Channel<Outgoing> _outgoing = Channel.CreateUnbounded<Outgoing>(new UnboundedChannelOptions { SingleReader = true, AllowSynchronousContinuations = true });

        private readonly IPendingCall?[] _pending = new IPendingCall?[PendingCapacity];
        private readonly byte[]?[] _prefixes = new byte[PendingCapacity][];
        private readonly Task _reader;
        private readonly object?[] _replySources = new object[PendingCapacity];
        private readonly IPendingCall?[] _reusable = new IPendingCall?[PendingCapacity];
        private readonly Task _sender;
        private readonly BinaryRequestSlots _slots = new();

        private readonly TcpClient _socket;
        private readonly CancellationTokenSource _stop = new();
        private readonly CancellationToken _stopToken;
        private readonly Stream _stream;

        /// <summary>The sign bit closes admission permanently. The remaining bits count active calls.</summary>
        private int _lifetimeState;

        private volatile bool _sending;

        private Connection(TcpClient socket, Stream stream, bool supportsMutationReplay, bool supportsExtendedFrames)
        {
            _socket = socket;
#if SQUIRIX_RPC_TRACE
            RpcTraceSink.Record(socket, "connected", (socket.Client.LocalEndPoint as System.Net.IPEndPoint)?.Port ?? 0, (socket.Client.RemoteEndPoint as System.Net.IPEndPoint)?.Port ?? 0);
#endif
            _stream = stream;
            SupportsMutationReplay = supportsMutationReplay;
            SupportsExtendedFrames = supportsExtendedFrames;
            _stopToken = _stop.Token;
            _alarm = new BinaryCallAlarm(_pending);
            _reader = ReadAsync();
            _sender = SendAsync();
        }

        private interface IPendingCall : IBinaryDeadline
        {
            bool BodyReady { get; }

            CancellationToken CancellationToken { get; }

            DateTime Deadline { get; }

            int Id { get; }

            IWireParser Parser { get; }

            void Cancel();

            void Complete(in BinaryClientReply reply);

            void MarkBodyReady();

            void Reject(Exception error);
        }

        internal bool IsAvailable => CheckAdmission(false);

        internal bool SupportsExtendedFrames { get; }

        internal bool SupportsMutationReplay { get; }

        public async ValueTask DisposeAsync()
        {
            Abort();
            await _stop.CancelAsync().ConfigureAwait(false);
            try
            {
#pragma warning disable VSTHRD003 // The socket tasks use ConfigureAwait(false) and have already been unblocked by Abort.
                await Task.WhenAll(_reader, _sender).ConfigureAwait(false);
#pragma warning restore VSTHRD003
            }
            finally
            {
                await _stream.DisposeAsync().ConfigureAwait(false);
                _stop.Dispose();
            }
        }

        internal static async Task<Connection> ConnectAsync(
            Uri endpoint,
            Func<CancellationToken, ValueTask<string>>? provider,
            SslClientAuthenticationOptions? tlsOptions,
            SessionIdentity? identity,
            CancellationToken token)
        {
            var (socket, tls, replay, extended) = await BinaryClientProtocol.ConnectAsync(endpoint, provider, tlsOptions, token, identity).ConfigureAwait(false);
            return new Connection(socket, tls, replay, extended);
        }

        internal void Abort()
        {
            if (BinaryConnectionLifetime.TryClose(ref _lifetimeState))
                CloseConnection();
        }

        internal ValueTask<T> SubmitOperationAsync<T>(BinaryOperation operation, WireMessage message, WireParser<T> parser, in BinaryCallOptions options)
            where T : WireMessage
        {
            var available = _slots.TryTake(out var id);
            var submitted = false;
            BinaryClientRequest request;
            try
            {
                request = PrepareOperation(operation, message, available, id, options.Direct);
                if (BinaryCallAlarm.HasExpired(options.Expires) || options.CancellationToken.IsCancellationRequested)
                    return ValueTask.FromCanceled<T>(ValidateCanceledRequest(in request, options.CancellationToken));
                submitted = true;
            }
            catch (Exception error) when (error is IOException or SocketException or InvalidDataException)
            {
                Abort();
                return ValueTask.FromException<T>(Unavailable(error));
            }
            catch (Exception error) when (error is SquirixTransportException or ArgumentException or OverflowException)
            {
                return ValueTask.FromException<T>(error);
            }
            finally
            {
                if (available && !submitted)
                    _slots.Release(id);
            }

            var preventReplay = BinaryClientProtocol.RequiresConfirmedOutcome(operation, SupportsMutationReplay, options.Direct != null);
            return available ? SubmitAsync(id, in request, parser, in options, preventReplay) : WaitForSlotAndSendAsync(request, parser, options, preventReplay);
        }

        private static int RemainingMilliseconds(IPendingCall item, DateTime now)
        {
            if (item.CancellationToken.IsCancellationRequested)
            {
                // CancelAsync can leave the callback queued while the peer answers a zero-budget frame.
                item.Cancel();
                return 0;
            }

            var remaining = Math.Min((item.Deadline - now).TotalMilliseconds, RpcAttemptTimeout.PerAttempt.TotalMilliseconds);
            return BinaryCallAlarm.HasExpired(item.Expires) ? 0 : Convert.ToInt32(Math.Max(0, Math.Ceiling(remaining)));
        }

        private static SquirixTransportException Unavailable(Exception? error = null) =>
            new(new CallStatus(CacheTransportStatusCode.Unavailable, "Binary connection closed.", error));

        private bool CheckAdmission(bool reserve) => reserve ? BinaryConnectionLifetime.TryEnter(ref _lifetimeState) : BinaryConnectionLifetime.IsOpen(in _lifetimeState);

        private void CloseConnection()
        {
            _ = _outgoing.Writer.TryComplete();
            _slots.Close();
            _alarm.Dispose();
            _socket.Dispose();
            for (var i = 0; i < _pending.Length; i++)
                Interlocked.Exchange(ref _pending[i], null)?.Complete(default);
        }

        private async ValueTask<int> ConsumeRepliesAsync(byte[] buffer, int available)
        {
            var offset = 0;
            while (available - offset >= Frames.ReplyBytes)
            {
                var (id, size, status) = Frames.ReadReply(buffer.AsSpan(offset));
                var header = Frames.ReplyBytes;
                if (size == Frames.ExtendedSize)
                {
                    header += Frames.ExtendedReplyBytes;
                    if (available - offset < header)
                        break;
                    size = Frames.ReadExtendedSize(buffer.AsSpan(offset + Frames.ReplyBytes));
                }

                if (id >= _pending.Length || Volatile.Read(ref _pending[id]) is not { BodyReady: true } pending)
                    throw new InvalidDataException("Unexpected binary cache reply.");

                var bodyOffset = offset + header;
                if (available - bodyOffset >= size)
                {
                    var reply = BinaryClientProtocol.ParseReply(pending.Parser, status, buffer.AsSpan(bodyOffset, size));
                    PublishReply(id, pending, in reply);
                    offset = bodyOffset + size;
                    continue;
                }

                if (size <= buffer.Length - header)
                    break;

                var prefix = buffer.AsMemory(bodyOffset, available - bodyOffset);
                var large = await BinaryClientProtocol.ReadPartialReplyAsync(_stream, pending.Parser, status, size, buffer, prefix, _stopToken).ConfigureAwait(false);
                PublishReply(id, pending, in large);
                return available;
            }

            return offset;
        }

        private bool PrepareFrame(in Outgoing outgoing, Span<byte> target, out BinaryClientRequest request, out bool filled)
        {
            var item = outgoing.Call;
            request = outgoing.Request;
            filled = false;
            if (request.Size >= 0)
                return true;
            var body = target.Length > Frames.RequestBytes ? target[Frames.RequestBytes..] : default;
            try
            {
                request = request.Measure(SupportsExtendedFrames, body);
                filled = !body.IsEmpty && request.Size <= body.Length;
                return true;
            }
            catch (Exception error) when (error is SquirixTransportException or ArgumentException or OverflowException)
            {
                if (Interlocked.Exchange(ref _pending[item.Id], null) == null)
                    return false;
                _slots.Release(item.Id);
                item.Reject(error);
                return false;
            }
        }

        private BinaryClientRequest PrepareOperation(BinaryOperation operation, WireMessage message, bool slotAvailable, int id, ClusterDirectHint? direct)
        {
            var senderBusy = _sending;
            var capture = senderBusy && slotAvailable ? _prefixes[id] ??= new byte[128] : null;
            return slotAvailable && !senderBusy
                ? BinaryClientProtocol.Capture(operation, message, SupportsMutationReplay, direct)
                : BinaryClientProtocol.PrepareRequest(operation, message, SupportsMutationReplay, SupportsExtendedFrames, capture, direct);
        }

        private void PublishReply(int id, IPendingCall pending, in BinaryClientReply reply)
        {
#if SQUIRIX_RPC_TRACE
            RpcTraceSink.Record(_socket, "reply", id, reply.Failure?.StatusCode.GetHashCode() ?? 0);
#endif
            if (Interlocked.Exchange(ref _pending[id], null) == null)
                return;

            _slots.Release(id);
            pending.Complete(in reply);
        }

        private async Task ReadAsync()
        {
            byte[]? buffer = null;
            try
            {
                // SslStream can wait for input before the session rents its first reply buffer.
                _ = await _stream.ReadAsync(Memory<byte>.Empty, _stopToken).ConfigureAwait(false);
                buffer = ArrayPool<byte>.Shared.Rent(Frames.MaxBatchBytes);
                var buffered = 0;
                while (IsAvailable)
                {
                    var read = await _stream.ReadAsync(buffer.AsMemory(buffered), _stopToken).ConfigureAwait(false);
                    if (read == 0)
                        return;
                    var available = buffered + read;
                    var consumed = await ConsumeRepliesAsync(buffer, available).ConfigureAwait(false);
                    buffered = available - consumed;
                    if (consumed != 0 && buffered != 0)
                        buffer.AsSpan(consumed, buffered).CopyTo(buffer);
                }
            }
            catch (Exception error) when (error is IOException or SocketException or OperationCanceledException or InvalidDataException or ObjectDisposedException)
            {
                // Stop the connection and release pending calls in the finally block.
            }
            finally
            {
                if (buffer != null)
                    ArrayPool<byte>.Shared.Return(buffer);
                Abort();
            }
        }

        private bool ReleaseAdmission(bool closeIfIdle = false)
        {
            BinaryConnectionLifetime.Leave(ref _lifetimeState);
            return closeIfIdle && BinaryConnectionLifetime.TryCloseIfIdle(ref _lifetimeState);
        }

        private async Task SendAsync()
        {
            byte[]? buffer = null;
            try
            {
                while (true)
                {
                    var ready = _outgoing.Reader.WaitToReadAsync(CancellationToken.None);
                    var handoff = !ready.IsCompletedSuccessfully;
                    if (!await ready.ConfigureAwait(false))
                        return;
                    if (handoff)
                        await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);
                    _sending = true;
                    buffer ??= ArrayPool<byte>.Shared.Rent(Frames.MaxBatchBytes);
                    await SendBatchAsync(buffer).ConfigureAwait(false);
                    _sending = false;
                }
            }
            catch (Exception error) when (error is IOException or SocketException or OperationCanceledException or InvalidDataException or ObjectDisposedException)
            {
                // Stop the connection and release pending calls in the finally block.
            }
            finally
            {
                if (buffer != null)
                    ArrayPool<byte>.Shared.Return(buffer, true);
                Abort();
            }
        }

        private async Task SendBatchAsync(byte[] buffer)
        {
            var size = 0;
            var now = TimeProvider.System.GetUtcNow().UtcDateTime;
            for (var count = 0; count < PendingCapacity && _outgoing.Reader.TryRead(out var outgoing); count++)
            {
                var item = outgoing.Call;
#if SQUIRIX_RPC_TRACE
                RpcTraceSink.Record(_socket, "dequeue", item.Id, item.Expires);
#endif
                if (!PrepareFrame(in outgoing, buffer.AsSpan(size), out var request, out var filled))
                    continue;

                var frameSize = request.HeaderBytes + request.Size;
                if (size > 0 && size + frameSize > buffer.Length)
                {
                    await _stream.WriteAsync(buffer.AsMemory(0, size), _stopToken).ConfigureAwait(false);
                    size = 0;
                }

                if (frameSize > buffer.Length)
                {
                    await SendLargeAsync(item, request, now, buffer).ConfigureAwait(false);
                    continue;
                }

                var timeout = RemainingMilliseconds(item, now);
#if SQUIRIX_RPC_TRACE
                RpcTraceSink.Record(_socket, "frame", item.Id, timeout);
#endif
                if (filled)
                    request.WriteHeader(buffer.AsSpan(size), item.Id, timeout);
                else
                    request.WriteTo(buffer.AsSpan(size), item.Id, timeout);
                item.MarkBodyReady();
                size += frameSize;
            }

            if (size > 0)
            {
#if SQUIRIX_RPC_TRACE
                RpcTraceSink.Record(_socket, "write", -1, size);
#endif
                await _stream.WriteAsync(buffer.AsMemory(0, size), _stopToken).ConfigureAwait(false);
#if SQUIRIX_RPC_TRACE
                RpcTraceSink.Record(_socket, "written", -1, size);
#endif
            }
        }

        private async Task SendLargeAsync(IPendingCall item, BinaryClientRequest request, DateTime now, byte[] buffer)
        {
            using var message = new WireSegments(buffer);
            _ = request.WriteTo(message, item.Id, RemainingMilliseconds(item, now));
            item.MarkBodyReady();
            await message.SendAsync(_stream, _stopToken).ConfigureAwait(false);
        }

        private ValueTask<T> SubmitAsync<T>(int id, in BinaryClientRequest request, WireParser<T> parser, in BinaryCallOptions options, bool preventReplay)
            where T : WireMessage
        {
            if (!CheckAdmission(true))
            {
                _slots.Release(id);
                return ValueTask.FromException<T>(Unavailable());
            }

            var pending = options.CancellationToken.CanBeCanceled
                ? new CancellableCall<T>(this, id, parser, in options, preventReplay)
                : PendingCall<T>.Rent(this, id, parser, in options, preventReplay);
            if (preventReplay && request.Size < 0)
                pending.UnmeasuredMutation = request.Message;
            var operation = pending.Operation;
#if SQUIRIX_RPC_TRACE
            RpcTraceSink.Record(_socket, "enqueue", id, options.Expires);
#endif
            Volatile.Write(ref _pending[id], pending);
            if (!_outgoing.Writer.TryWrite(new Outgoing(pending, request)))
            {
                if (Interlocked.Exchange(ref _pending[id], null) != null)
                    pending.Reject(Unavailable());
                return operation;
            }

            pending.WatchCancellation();
            if (options.Expires != 0)
                _alarm.Watch(options.Expires);
            return operation;
        }

        private CancellationToken ValidateCanceledRequest(in BinaryClientRequest request, CancellationToken token)
        {
            if (request.Size < 0)
                _ = request.Measure(SupportsExtendedFrames, default);
            return token.IsCancellationRequested ? token : new CancellationToken(true);
        }

        private async ValueTask<T> WaitForSlotAndSendAsync<T>(BinaryClientRequest request, WireParser<T> parser, BinaryCallOptions options, bool preventReplay)
            where T : WireMessage
        {
            using var deadline = BinaryCallAlarm.Materialize(in options);
            if (deadline != null)
                options = options with { Expires = 0, CancellationToken = deadline.Token };
            int id;
            try
            {
                id = await _slots.WaitAsync(options.CancellationToken).ConfigureAwait(false);
            }
            catch (ChannelClosedException error)
            {
                throw Unavailable(error);
            }

            return await SubmitAsync(id, in request, parser, in options, preventReplay).ConfigureAwait(false);
        }

        private readonly record struct Outgoing(IPendingCall Call, BinaryClientRequest Request);

        private sealed class CancellableCall<T> : PendingCall<T>
            where T : WireMessage
        {
            private CancellationTokenRegistration _registration;
            private int _registrationState;

            internal CancellableCall(Connection connection, int id, IWireParser parser, in BinaryCallOptions options, bool preventReplay)
                : base(connection, id, parser, in options, preventReplay)
            {
            }

            public override bool IsLive => base.IsLive && !CancellationToken.IsCancellationRequested;

            internal override void WatchCancellation()
            {
                if (IsCompleted)
                    return;

                _registration = CancellationToken.UnsafeRegister(
                    static state =>
                    {
                        if (state is CancellableCall<T> pending)
                            pending.Cancel();
                    },
                    this);

                // If the reply won during registration, this thread owns its cleanup.
                if (Interlocked.CompareExchange(ref _registrationState, 1, 0) == 2)
                    _ = _registration.Unregister();
            }

            protected override void ReleaseRegistration()
            {
                if (Interlocked.Exchange(ref _registrationState, 2) == 1)
                    _ = _registration.Unregister();
            }
        }

        private class PendingCall<T> : IPendingCall
            where T : WireMessage
        {
            private readonly Connection _connection;
            private volatile bool _bodyReady;
            private long _expires;
            private BinaryCallOptions _options;
            private bool _preventReplay;
            private ReplySource<T>? _result;

            internal PendingCall(Connection connection, int id, IWireParser parser, in BinaryCallOptions options, bool preventReplay)
            {
                _connection = connection;
                _result = Interlocked.Exchange(ref connection._replySources[id], null) as ReplySource<T> ?? new ReplySource<T>(connection._replySources, id);
                Id = id;
                Parser = parser;
                _options = options;
                _preventReplay = preventReplay;
                _expires = options.Expires;
            }

            public bool BodyReady => _bodyReady;

            public CancellationToken CancellationToken => _options.CancellationToken;

            public DateTime Deadline => _options.Deadline;

            public long Expires => BinaryCallLifetime.ReadExpiry(in _expires);

            public int Id { get; }

            public virtual bool IsLive => !IsCompleted;

            public IWireParser Parser { get; private set; }

            internal ValueTask<T> Operation => Result.Operation;

            internal WireMessage? UnmeasuredMutation { get; set; }

            protected bool IsCompleted => BinaryCallLifetime.IsCompleted(in _expires);

            private ReplySource<T> Result => _result ?? ThrowCompleted();

            public void Cancel()
            {
                if (!TryClaimCompletion())
                    return;
                CancelClaimed();
            }

            public void Complete(in BinaryClientReply reply)
            {
                if (!TryClaimCompletion())
                    return;
                _ = _connection.ReleaseAdmission();
                ReleaseRegistration();
                if (reply.Response is T response)
                {
                    Result.SetResult(response);
                    if (_options.CancellationToken.CanBeCanceled)
                        return;
                    _options = default;
                    _result = null;
                    _ = Interlocked.CompareExchange(ref _connection._reusable[Id], this, null);
                }
                else if (_preventReplay && BinaryClientProtocol.IsOutcomeUnconfirmed(reply.Failure))
                {
                    Result.SetException(BinaryClientProtocol.UnknownOutcome(reply.Failure));
                }
                else
                {
                    Result.SetException(reply.Failure ?? Unavailable());
                }
            }

            public void Expire(long observed)
            {
                if (BinaryCallLifetime.TryExpire(ref _expires, observed))
                    CancelClaimed();
            }

            public void MarkBodyReady()
            {
                UnmeasuredMutation = null;
                _bodyReady = true;
            }

            public void Reject(Exception error)
            {
                if (!TryClaimCompletion())
                    return;
                _ = _connection.ReleaseAdmission();
                ReleaseRegistration();
                Result.SetException(error);
            }

            internal static PendingCall<T> Rent(Connection connection, int id, IWireParser parser, in BinaryCallOptions options, bool preventReplay)
            {
                if (Interlocked.Exchange(ref connection._reusable[id], null) is not PendingCall<T> item)
                    return new PendingCall<T>(connection, id, parser, in options, preventReplay);
                item._options = options;
                item.Parser = parser;
                item._preventReplay = preventReplay;
                item._bodyReady = false;
                item._result = Interlocked.Exchange(ref connection._replySources[id], null) as ReplySource<T> ?? new ReplySource<T>(connection._replySources, id);
                BinaryCallLifetime.Start(ref item._expires, options.Expires);
                return item;
            }

            internal virtual void WatchCancellation()
            {
            }

            protected virtual void ReleaseRegistration()
            {
            }

            private static ReplySource<T> ThrowCompleted() => throw new InvalidOperationException("The request has completed.");

            private void CancelClaimed()
            {
                var timedOut = !_options.CallerToken.IsCancellationRequested;
#if SQUIRIX_RPC_TRACE
                RpcTraceSink.Record(_connection._socket, timedOut ? "deadline" : "cancel", Id, _options.Expires);
#endif
                var token = timedOut && _options.Expires != 0 ? new CancellationToken(true) : CancellationToken;
                ReleaseRegistration();
                var validationError = timedOut ? ValidateUnsentMutation() : null;
                var close = _connection.ReleaseAdmission(timedOut && validationError == null);
                Result.SetException(validationError ?? (timedOut && _preventReplay ? BinaryClientProtocol.UnknownOutcome() : new OperationCanceledException(token)));
                if (close)
                    _connection.CloseConnection();
            }

            private bool TryClaimCompletion() => BinaryCallLifetime.TryComplete(ref _expires);

            private Exception? ValidateUnsentMutation()
            {
                if (UnmeasuredMutation is not { } message)
                    return null;
                try
                {
                    // A single-copy mutation omits its operation ID. Size-only validation never reads the payload bytes.
                    var request = new BinaryClientRequest(0, message, -1, string.Empty, 0, false);
                    _ = request.Measure(_connection.SupportsExtendedFrames, default);
                    return null;
                }
                catch (Exception error) when (error is SquirixTransportException or ArgumentException or OverflowException)
                {
                    return error;
                }
            }
        }

        private sealed class ReplySource<T> : IValueTaskSource<T>
            where T : WireMessage
        {
            private readonly int _id;
            private readonly object?[] _replySources;
            private ManualResetValueTaskSourceCore<T> _result;

            internal ReplySource(object?[] replySources, int id)
            {
                _replySources = replySources;
                _result.RunContinuationsAsynchronously = true;
                _id = id;
            }

            internal ValueTask<T> Operation => new(this, _result.Version);

            public T GetResult(short token)
            {
                if (_result.GetStatus(token) == ValueTaskSourceStatus.Pending)
                    throw new InvalidOperationException("The reply has not arrived.");
                try
                {
                    return _result.GetResult(token);
                }
                finally
                {
                    _result.Reset();
                    _ = Interlocked.CompareExchange(ref _replySources[_id], this, null);
                }
            }

            public ValueTaskSourceStatus GetStatus(short token) => _result.GetStatus(token);

            public void OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags) =>
                _result.OnCompleted(continuation, state, token, flags);

            internal void SetException(Exception error) => _result.SetException(error);

            internal void SetResult(T value) => _result.SetResult(value);
        }
    }
}
