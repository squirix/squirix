using System;
using System.Buffers;
using System.Diagnostics;
using System.IO;
using System.Net;
using System.Net.Http;
using System.Net.Security;
using System.Net.Sockets;
using System.Runtime.CompilerServices;
using System.Security.Authentication;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Transport;
using Squirix.Server.Core;
using Squirix.Server.Node.Observability;
using Squirix.Transport.Wire;

namespace Squirix.Server.Networking.Scurry;

/// <summary>Multiplexes correlated requests over a bounded pool of mutually authenticated peer streams.</summary>
internal sealed partial class NativePeerClient : IPeerDeadlineClient, IDisposable
{
    private static readonly TimeSpan ElectionConnectTimeout = TimeSpan.FromSeconds(3);
    private static readonly TimeSpan HandshakeTimeout = TimeSpan.FromSeconds(5);
    private static readonly TimeSpan IdleScanInterval = TimeSpan.FromSeconds(1);

    private readonly PeerHostAddresses _addresses;
    private readonly TrackedConnections _connections;
    private readonly (TimeSpan Timeout, TimeProvider Clock) _dial;
    private readonly (byte[] Bytes, bool IsDigest) _fingerprint;
    private readonly (PeerLane Regular, PeerLane Delegated, PeerLane Transfer) _lanes = (new PeerLane(PeerFrames.MaxInFlight), new PeerLane(1), new PeerLane(1));
    private readonly string _peer;
    private readonly Func<CancellationToken, ValueTask<EndPoint>>? _resolveEndpoint;
    private readonly CancellationTokenSource _shutdown = new();
    private readonly Lock _sync = new();
    private readonly SslClientAuthenticationOptions _tls;
    private readonly PeerHandshakeVerifier _verifier;
    private bool _closed;
    private ITimer? _idleMonitor;
    private long _lastDialTimeout;

    internal NativePeerClient(
        (Uri Address, string Id) target,
        MtlsCertificate material,
        PeerHandshakeVerifier verifier,
        TrackedConnections connections,
        (TimeSpan Timeout, TimeProvider Clock) dial,
        string? fingerprint,
        PeerSocketOptions? options = null)
    {
        var (address, peer) = target;
        _addresses = new PeerHostAddresses(new DnsEndPoint(address.DnsSafeHost, address.Port), Dns.GetHostAddressesAsync);
        _peer = peer;
        _verifier = verifier;
        _connections = connections;
        _dial = dial;
        _fingerprint = PeerFrames.EncodeFingerprint(fingerprint);
        _resolveEndpoint = options?.ResolveEndpoint;
        _tls = options?.Tls ?? CreateTlsOptions(address.DnsSafeHost, peer, material, verifier);
        if (options == null)
            return;
        _tls.TargetHost = address.DnsSafeHost;
        _tls.ApplicationProtocols = [PeerFrames.Protocol];
    }

    internal Action<PeerExchangeTiming>? ObserveExchange { get; init; }

    internal Action<long>? RequestSent { get; init; }

    public void Dispose()
    {
        lock (_sync)
        {
            if (_closed)
                return;
            _closed = true;
            _idleMonitor?.Dispose();
            _lanes.Delegated.Dispose();
            _lanes.Regular.Dispose();
            _lanes.Transfer.Dispose();
        }

        _shutdown.Cancel();
        _shutdown.Dispose();
    }

    public Task<T> SendAsync<T>(PeerOperation operation, WireMessage request, WireParser<T> parser, CancellationToken cancellationToken)
        where T : WireMessage => SendWithDeadlineAsync(operation, request, parser, null, cancellationToken);

    /// <inheritdoc />
    public Task<T> SendElectionAsync<T>(
        PeerOperation operation,
        WireMessage request,
        WireParser<T> parser,
        (TimeSpan Timeout, TimeProvider Clock) replyBudget,
        CancellationToken cancellationToken)
        where T : WireMessage => ExchangeAsync(operation, request, parser, replyBudget, null, cancellationToken);

    public Task<T> SendWithDeadlineAsync<T>(PeerOperation operation, WireMessage request, WireParser<T> parser, ServerDeadlineBudget? budget, CancellationToken cancellationToken)
        where T : WireMessage =>
        budget is { } deadline
            ? SendWithinBudgetAsync(operation, request, parser, deadline, cancellationToken)
            : ExchangeAsync(operation, request, parser, null, null, cancellationToken);

    internal static SslClientAuthenticationOptions CreateTlsOptions(string host, string peer, MtlsCertificate material, PeerHandshakeVerifier verifier) => PeerClientTls.Create(
        host,
        material,
        PeerFrames.Protocol,
        (_, presented, _, _) => presented is X509Certificate2 certificate && verifier.VerifyExpectedPeer(certificate, peer));

    internal static Task<T> ReadReplyAsync<T>(Stream stream, WireParser<T> parser, Memory<byte> header, CancellationToken cancellationToken)
        where T : WireMessage => ReplyReader.ReadAsync(stream, parser, header, cancellationToken);

    internal static string TraceText(string? value, int limit, out int byteCount)
    {
        if (!string.IsNullOrEmpty(value) && value.Length <= limit)
        {
            try
            {
                var count = PeerFrames.Text.GetByteCount(value);
                if (count <= limit)
                {
                    byteCount = count;
                    return value;
                }
            }
            catch (EncoderFallbackException)
            {
                // A malformed activity value is omitted from the peer frame.
            }
        }

        byteCount = 0;
        return string.Empty;
    }

    private static TimedCancellation? StartReplyTimeout(
        PeerOperation operation,
        (TimeSpan Timeout, TimeProvider Clock)? vote,
        ServerDeadlineBudget? budget,
        CancellationToken parent)
    {
        if (vote == null && (budget != null || operation == PeerOperation.TransferReplicaState))
            return null;

        var (timeout, clock) = vote ?? (RpcAttemptTimeout.OperationDeadline, TimeProvider.System);
        return new TimedCancellation(timeout, clock, parent);
    }

    private async ValueTask<PeerLane> AcquireWriterAsync(PeerOperation operation, (TimeSpan Timeout, TimeProvider Clock)? election, CancellationToken token)
    {
        using var admission = election is { } vote ? new TimedCancellation(vote.Timeout, vote.Clock, token) : null;
        var waiting = admission?.Token ?? token;
        var lane = operation switch
        {
            PeerOperation.RespForward => _lanes.Delegated,
            PeerOperation.TransferReplicaState or PeerOperation.RangeHandoff => _lanes.Transfer,
            _ => _lanes.Regular,
        };
        await lane.Capacity.WaitAsync(waiting).ConfigureAwait(false);
        try
        {
            await lane.Writer.WaitAsync(waiting).ConfigureAwait(false);
            return lane;
        }
        catch
        {
            lane.Capacity.Release();
            throw;
        }
    }

    private ITimer CreateIdleMonitor()
    {
        if (ExecutionContext.IsFlowSuppressed())
            return Start();
        using var suppression = ExecutionContext.SuppressFlow();
        return Start();

        ITimer Start()
        {
            return TimeProvider.System.CreateTimer(static state => (state as NativePeerClient)?.RemoveClosedSessions(), this, IdleScanInterval, IdleScanInterval);
        }
    }

    private (PeerFrames.Request Frame, RequestMetadata Metadata) CreateRequest(PeerOperation operation, int size)
    {
        var activity = Activity.Current;
        var context = activity is { IdFormat: ActivityIdFormat.W3C } ? activity.Context : default;
        var binaryParent = context.TraceId != default && context.SpanId != default;
        var parentBytes = WireTraceParent.ByteCount;
        var parent = binaryParent ? string.Empty : TraceText(activity?.Id, Frames.MaxTraceParentLength, out parentBytes);
        var state = TraceText(activity?.TraceStateString, Frames.MaxTraceStateLength, out var stateBytes);
        var frame = new PeerFrames.Request(size, -1, operation, _fingerprint.Bytes.Length, parentBytes, stateBytes, _fingerprint.IsDigest, binaryParent);
        return (frame, new RequestMetadata(parent, state, context));
    }

    private async ValueTask<Stream> DialAsync(CancellationToken handshake, CancellationToken cancellationToken)
    {
        using var dial = new TimedCancellation(_dial.Timeout, _dial.Clock, handshake);
        var dialToken = dial.Token;
        try
        {
            var endpoint = _resolveEndpoint == null ? _addresses.Endpoint : await _resolveEndpoint(dialToken).ConfigureAwait(false);
            var addresses = _resolveEndpoint == null ? await _addresses.ResolveAsync(dialToken).ConfigureAwait(false) : null;
            var network = await TrackedConnectionStream.ConnectAsync(_connections, endpoint, dialToken, addresses).ConfigureAwait(false);
            _ = Interlocked.Exchange(ref _lastDialTimeout, 0);
            return network;
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            if (_fingerprint.Bytes.Length != 0)
                _ = Interlocked.Exchange(ref _lastDialTimeout, _dial.Clock.GetTimestamp());
            throw new SocketException(Unsafe.BitCast<SocketError, int>(SocketError.TimedOut));
        }
    }

    private async Task<T> ExchangeAsync<T>(
        PeerOperation operation,
        WireMessage request,
        WireParser<T> parser,
        (TimeSpan Timeout, TimeProvider Clock)? replyBudget,
        ServerDeadlineBudget? budget,
        CancellationToken cancellationToken)
        where T : WireMessage
    {
        var size = request.CalculateSize();
        if (size > Frames.MaxExtendedBodyBytes)
            throw new ServerCallException(FrameStatus.ResourceExhausted, "The request exceeds the peer message limit.");

        var (header, metadata) = CreateRequest(operation, size);
        var sent = false;
        var lane = await AcquireWriterAsync(operation, replyBudget, cancellationToken).ConfigureAwait(false);
        var timing = ObserveExchange == null ? null : new PeerExchangeTiming(_peer, operation);
        CancellationTokenSource? replyTimeout = null;
        try
        {
            var call = new PendingCall<T>(parser);
            PeerSession session;
            var token = cancellationToken;
            try
            {
                session = await GetSessionAsync(lane, replyBudget?.Clock, timing, token).ConfigureAwait(false);
                timing?.Ready = Stopwatch.GetTimestamp();
                replyTimeout = StartReplyTimeout(operation, replyBudget, budget, token);
                token = replyTimeout?.Token ?? token;

                var ticks = PeerDeadline.RemainingBudget(budget);
                token.ThrowIfCancellationRequested();
                var id = session.Register(call);
                var frame = header with { Id = id, Budget = ticks ?? -1 };
                timing?.Write = Stopwatch.GetTimestamp();
                sent = true;
                await WriteFrameAsync(session, request, frame, metadata, token).ConfigureAwait(false);
            }
            finally
            {
                lane.Writer.Release();
            }

            timing?.Read = Stopwatch.GetTimestamp();
            var result = await call.WaitAsync(operation == PeerOperation.RespForward ? session : null, token).ConfigureAwait(false);
            timing?.Replied = true;
            return result;
        }
        catch (OperationCanceledException) when (sent && replyBudget == null && !cancellationToken.IsCancellationRequested)
        {
            throw new ServerCallException(FrameStatus.DeadlineExceeded, "The peer did not complete the request before the transport timeout.");
        }
        catch (Exception error) when (error is IOException or SocketException or AuthenticationException || (sent && error is ObjectDisposedException))
        {
            throw new ServerCallException(FrameStatus.Unavailable, "Peer request failed.", sent ? null : new HttpRequestException(HttpRequestError.ConnectionError, "Could not establish the peer connection.", error));
        }
        finally
        {
            replyTimeout?.Dispose();
            if (!sent)
                lane.Capacity.Release();
            if (timing != null)
            {
                timing.Finish(cancellationToken.IsCancellationRequested);
                ObserveExchange!(timing);
            }
        }
    }

    private async ValueTask<PeerSession> GetSessionAsync(PeerLane lane, TimeProvider? electionClock, PeerExchangeTiming? timing, CancellationToken cancellationToken)
    {
        CancellationToken shutdown;
        lock (_sync)
        {
            ObjectDisposedException.ThrowIf(_closed, this);
            if (lane.Session is { } session)
            {
                if (session is { CanReuse: true, RemoteCertificate: X509Certificate2 cert } && _verifier.VerifyExpectedPeer(cert, _peer))
                    return session;
                session.Close(new IOException("The peer connection can no longer be reused."));
            }

            shutdown = _shutdown.Token;
        }

        ThrowIfRecentDialTimedOut();
        timing?.Dial = Stopwatch.GetTimestamp();

        // Allow a cold election connection time for TLS while preserving the dial timeout.
        var (limit, clock) = electionClock == null ? (HandshakeTimeout, TimeProvider.System) : (ElectionConnectTimeout, electionClock);
        using var coldDeadline = new CancellationTokenSource(limit, clock);
        using var handshake = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, coldDeadline.Token, shutdown);

        var network = await DialAsync(handshake.Token, cancellationToken).ConfigureAwait(false);
        PeerSession? connection = new(network, lane, _sync);
        try
        {
            timing?.Tls = Stopwatch.GetTimestamp();
            await connection.AuthenticateAsClientAsync(_tls, handshake.Token).ConfigureAwait(false);
            if (electionClock != null)
                handshake.Token.ThrowIfCancellationRequested();

            if (connection.NegotiatedApplicationProtocol != PeerFrames.Protocol)
                throw new AuthenticationException("The node did not negotiate the required Squirix peer protocol.");
            lock (_sync)
            {
                ObjectDisposedException.ThrowIf(_closed, this);
                lane.Session = connection;
                _idleMonitor ??= CreateIdleMonitor();
                connection.StartReader();
                var owned = connection;
                connection = null;
                return owned;
            }
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            throw new SocketException(Unsafe.BitCast<SocketError, int>(SocketError.TimedOut));
        }
        finally
        {
            if (connection != null)
                await connection.DisposeAsync().ConfigureAwait(false);
        }
    }

    private void RemoveClosedSessions()
    {
        lock (_sync)
        {
            _lanes.Delegated.Session?.Expire();
            _lanes.Regular.Session?.Expire();
            _lanes.Transfer.Session?.Expire();
            if (_lanes.Regular.Session == null && _lanes.Transfer.Session == null && _lanes.Delegated.Session == null)
            {
                _idleMonitor?.Dispose();
                _idleMonitor = null;
            }
        }
    }

    private async Task<T> SendWithinBudgetAsync<T>(
        PeerOperation operation,
        WireMessage request,
        WireParser<T> parser,
        ServerDeadlineBudget budget,
        CancellationToken cancellationToken)
        where T : WireMessage
    {
        var ticks = PeerDeadline.RemainingBudget(budget)!.Value;
        using var timeout = new TimedCancellation(TimeSpan.FromTicks(ticks), budget.Clock, cancellationToken);
        try
        {
            return await ExchangeAsync(operation, request, parser, null, budget, timeout.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (timeout.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
        {
            throw new ServerCallException(FrameStatus.DeadlineExceeded, "Request deadline exceeded.");
        }
    }

    private void ThrowIfRecentDialTimedOut()
    {
        var timedOut = Interlocked.Read(ref _lastDialTimeout);
        if (timedOut != 0 && _dial.Clock.GetElapsedTime(timedOut) < _dial.Timeout)
            throw new SocketException(Unsafe.BitCast<SocketError, int>(SocketError.TimedOut));
    }

    private async Task WriteFrameAsync(PeerSession session, WireMessage request, PeerFrames.Request frame, RequestMetadata metadata, CancellationToken token)
    {
        try
        {
            await WriteRequestAsync(session, request, frame, metadata, token).ConfigureAwait(false);
        }
        catch
        {
            session.Close(new IOException("The peer request write was interrupted."));
            throw;
        }
    }

    private async Task WriteRequestAsync(Stream stream, WireMessage request, PeerFrames.Request frame, RequestMetadata metadata, CancellationToken cancellationToken)
    {
        if (frame.Body > EntryLimits.MaxSendMessageSizeBytes)
        {
            using var message = new WireSegments();
            var wireFrame = frame with { Body = Frames.ExtendedSize };
            var headerSize = PeerFrames.RequestBytes + sizeof(int) + frame.Metadata;
            var header = message.GetMemory(headerSize);
            WriteRequestHeader(header.Span, in wireFrame, metadata, frame.Body);
            message.Advance(headerSize);
            request.WriteTo(message);
            await message.SendAsync(stream, cancellationToken).ConfigureAwait(false);
            RequestSent?.Invoke(Convert.ToInt64(headerSize) + frame.Body);
            return;
        }

        var bodyOffset = PeerFrames.RequestBytes + frame.Metadata;
        var length = checked(bodyOffset + frame.Body);
        var packet = ArrayPool<byte>.Shared.Rent(length);
        try
        {
            WriteRequestHeader(packet, in frame, metadata, null);
            request.WriteTo(packet.AsSpan(bodyOffset, frame.Body));
            await stream.WriteAsync(packet.AsMemory(0, length), cancellationToken).ConfigureAwait(false);
            RequestSent?.Invoke(length);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(packet, true);
        }
    }

    private void WriteRequestHeader(Span<byte> header, in PeerFrames.Request frame, RequestMetadata metadata, int? size)
    {
        PeerFrames.WriteRequest(header, in frame);
        var offset = PeerFrames.RequestBytes;
        if (size is { } extended)
        {
            Frames.WriteExtendedSize(header[offset..], extended);
            offset += sizeof(int);
        }

        _fingerprint.Bytes.AsSpan().CopyTo(header[offset..]);
        offset += _fingerprint.Bytes.Length;
        if (frame.TraceParentIsBinary)
            WireTraceParent.Write(header[offset..], metadata.Context);
        else
            _ = PeerFrames.Text.GetBytes(metadata.Parent, header[offset..]);

        _ = PeerFrames.Text.GetBytes(metadata.State, header[(offset + frame.Parent)..]);
    }

    private sealed record RequestMetadata(string Parent, string State, ActivityContext Context);

    private static class ReplyReader
    {
        internal static async Task<T> ReadAsync<T>(Stream stream, WireParser<T> parser, Memory<byte> header, CancellationToken cancellationToken)
            where T : WireMessage
        {
            await stream.ReadExactlyAsync(header, cancellationToken).ConfigureAwait(false);
            var dimensions = await ReadDimensionsAsync(stream, header, cancellationToken).ConfigureAwait(false);
            return await ReadBodyAsync(stream, parser, header, dimensions, cancellationToken).ConfigureAwait(false);
        }

        internal static async Task<T> ReadBodyAsync<T>(
            Stream stream,
            WireParser<T> parser,
            Memory<byte> header,
            (int Status, int Size) dimensions,
            CancellationToken cancellationToken)
            where T : WireMessage
        {
            var (status, size) = dimensions;
            try
            {
                byte? prefix = null;
                if (status == 0 && size > Frames.MaxBatchBytes)
                {
                    if (ReferenceEquals(parser, GetDistributedAsyncResponse.Parser))
                        return await ReadOwnedReplyAsync(stream, parser, size, null, cancellationToken).ConfigureAwait(false);

                    if (ReferenceEquals(parser, GetValueAsyncResponse.Parser))
                    {
                        await stream.ReadExactlyAsync(header[..1], cancellationToken).ConfigureAwait(false);
                        prefix = header.Span[0];
                        if (GetValueAsyncResponse.HasRawPayload(prefix.Value))
                            return await ReadOwnedReplyAsync(stream, parser, size, prefix, cancellationToken).ConfigureAwait(false);
                    }
                }

                if (status == 0 && size > Frames.MaxResponseBytes)
                    return await ReadOwnedReplyAsync(stream, parser, size, prefix, cancellationToken).ConfigureAwait(false);

                var buffer = ArrayPool<byte>.Shared.Rent(size);
                try
                {
                    var offset = PlaceReplyPrefix(buffer, prefix);
                    await stream.ReadExactlyAsync(buffer.AsMemory(offset, size - offset), cancellationToken).ConfigureAwait(false);
                    return status == 0
                        ? parser.ParseFrom(buffer, 0, size)
                        : throw new ServerCallException(Unsafe.BitCast<int, FrameStatus>(status), BinaryCallError.Parser.ParseFrom(buffer, 0, size));
                }
                finally
                {
                    ArrayPool<byte>.Shared.Return(buffer, true);
                }
            }
            catch (InvalidDataException)
            {
                throw new ServerCallException(FrameStatus.DataLoss, "Malformed peer response.");
            }
        }

        internal static async ValueTask<(int Status, int Size)> ReadDimensionsAsync(Stream stream, Memory<byte> header, CancellationToken cancellationToken)
        {
            (int Status, int Size) dimensions;
            try
            {
                dimensions = PeerFrames.ReadReply(header.Span);
                if (dimensions.Size == Frames.ExtendedSize)
                {
                    await stream.ReadExactlyAsync(header[..Frames.ExtendedReplyBytes], cancellationToken).ConfigureAwait(false);
                    dimensions.Size = Frames.ReadExtendedSize(header.Span);
                }
            }
            catch (InvalidDataException error)
            {
                throw new ServerCallException(FrameStatus.DataLoss, "Malformed peer response header.", error);
            }

            return dimensions;
        }

        private static int PlaceReplyPrefix(byte[] buffer, byte? prefix)
        {
            if (prefix is not { } value)
                return 0;

            buffer[0] = value;
            return 1;
        }

        [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
        private static async ValueTask<T> ReadOwnedReplyAsync<T>(Stream stream, WireParser<T> parser, int size, byte? prefix, CancellationToken cancellationToken)
            where T : WireMessage
        {
            var body = GC.AllocateUninitializedArray<byte>(size);
            var offset = PlaceReplyPrefix(body, prefix);
            await stream.ReadExactlyAsync(body.AsMemory(offset), cancellationToken).ConfigureAwait(false);

            // The response may outlive this connection while its bytes are encoded for the SDK.
            return parser.ParseBorrowed(body);
        }
    }
}
