using System;
using System.Buffers;
using System.Collections.Generic;
using System.IO;
using System.Net;
using System.Net.Security;
using System.Runtime.CompilerServices;
using System.Security.Cryptography.X509Certificates;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Adapters.Requests;
using Squirix.Server.Adapters.Wire.Replication;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Transport;
using Squirix.Server.Composition;
using Squirix.Server.Core;
using Squirix.Server.Errors;
using Squirix.Server.Networking.Scurry;
using Squirix.Server.Node.Observability;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Threading;
using Squirix.Transport.Wire;

namespace Squirix.Server.Networking.Peer;

/// <summary>Dispatches authenticated peer frames on the cluster listener.</summary>
internal sealed class NativePeerEndpoint
{
    private static readonly TimeSpan FrameReceiveTimeout = TimeSpan.FromSeconds(30);
    private readonly int _port;
    private readonly bool _replication;

    private readonly IServiceProvider _services;
    private readonly VerifiedPeerCertificates _verifier;

    internal NativePeerEndpoint(IServiceProvider services, int port, bool replication)
    {
        _services = services;
        _verifier = services.Require<VerifiedPeerCertificates>();
        _port = port;
        _replication = replication;
    }

    internal static async ValueTask<bool> TryReadHeaderAsync(Stream stream, Memory<byte> header, TimeProvider clock, CancellationToken graceful)
    {
        using var idle = new TimedCancellation(PeerFrames.IdleTimeout, clock, graceful);
        var read = await stream.ReadAtLeastAsync(header, header.Length, false, idle.Token).ConfigureAwait(false);
        return read switch
        {
            0 => false,
            _ when read == header.Length => true,
            _ => throw new EndOfStreamException($"Peer connection ended after {read} of {header.Length} request header bytes."),
        };
    }

    internal static async Task WriteAsync(Stream stream, BinaryResponse reply, TimeProvider clock, CancellationToken abort, long id = 1)
    {
        using var writing = new TimedCancellation(RpcAttemptTimeout.OperationDeadline, clock, abort);
        var length = reply.Payload?.CalculateSize() ?? 0;
        if (length > Frames.MaxExtendedBodyBytes)
        {
            reply = new BinaryResponse(FrameStatus.ResourceExhausted);
            length = 0;
        }

        if (length > EntryLimits.MaxSendMessageSizeBytes)
        {
            using var message = new WireSegments();
            const int headerSize = PeerFrames.ReplyBytes + Frames.ExtendedReplyBytes;
            var header = message.GetMemory(headerSize);
            PeerFrames.WriteReply(header.Span, Unsafe.BitCast<FrameStatus, int>(reply.Status), Frames.ExtendedSize, id);
            Frames.WriteExtendedSize(header.Span[PeerFrames.ReplyBytes..], length);
            message.Advance(headerSize);
            reply.Payload!.WriteTo(message);
            await message.SendAsync(stream, writing.Token).ConfigureAwait(false);
            return;
        }

        var packet = ArrayPool<byte>.Shared.Rent(PeerFrames.ReplyBytes + length);
        try
        {
            PeerFrames.WriteReply(packet, Unsafe.BitCast<FrameStatus, int>(reply.Status), length, id);
            reply.Payload?.WriteTo(packet.AsSpan(PeerFrames.ReplyBytes, length));
            await stream.WriteAsync(packet.AsMemory(0, PeerFrames.ReplyBytes + length), writing.Token).ConfigureAwait(false);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(packet, true);
        }
    }

    internal async Task ServeAsync(SslStream stream, IPEndPoint remote, CancellationToken graceful, CancellationToken abort)
    {
        ArgumentNullException.ThrowIfNull(remote);
        if (stream.NegotiatedApplicationProtocol != PeerFrames.Protocol || stream.RemoteCertificate is not X509Certificate2 certificate)
            return;
        using var buffer = MemoryPool<byte>.Shared.Rent(PeerFrames.RequestBytes);
        var header = buffer.Memory[..PeerFrames.RequestBytes];
        using var stopped = CancellationTokenSource.CreateLinkedTokenSource(abort);
        using var reading = CancellationTokenSource.CreateLinkedTokenSource(graceful, stopped.Token);
        using var writer = new AsyncSemaphore(1);
        var connection = new Connection(stream, certificate, writer, stopped, reading.Token);
        var calls = new List<Task>(PeerFrames.MaxInFlight);
        long lastId = 0;
        try
        {
            while (!reading.IsCancellationRequested)
            {
                if (!await ReadWhileServingAsync(stream, header, calls, reading.Token).ConfigureAwait(false))
                    break;
                var frame = PeerFrames.ReadRequest(header.Span);
                if (frame.Id <= lastId || !_verifier.TryVerify(certificate, out _))
                    break;
                lastId = frame.Id;

                // The next header is safe to read only once this call owns its complete body.
                var consumed = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
                calls.Add(ReceiveAsync(connection, header, frame, consumed));
                if (!await consumed.Task.ConfigureAwait(false))
                    break;
            }
        }
        finally
        {
            // Drain admitted requests on graceful host shutdown. A lost transport cannot deliver their replies.
            if (!graceful.IsCancellationRequested)
                await stopped.CancelAsync().ConfigureAwait(false);
            await Task.WhenAll(calls).ConfigureAwait(false);
        }
    }

    private static string? ReadTraceParent(in PeerFrames.Request frame, byte[] metadata)
    {
        if (frame.Parent == 0)
            return null;

        var bytes = metadata.AsSpan(frame.Fingerprint, frame.Parent);
        return frame.TraceParentIsBinary ? WireTraceParent.Read(bytes) : PeerFrames.Text.GetString(bytes);
    }

    private static async Task<bool> ReadWhileServingAsync(Stream stream, Memory<byte> header, List<Task> calls, CancellationToken token)
    {
        if (calls.Count == PeerFrames.MaxInFlight)
            _ = await Task.WhenAny(calls).ConfigureAwait(false);

        _ = calls.RemoveAll(static call => call.IsCompletedSuccessfully);
        if (calls.Count == 0)
            return await TryReadHeaderAsync(stream, header, TimeProvider.System, token).ConfigureAwait(false);

        // A long-running request is activity. Start the idle timer only once all of its replies have been written.
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(token);
        var read = stream.ReadAtLeastAsync(header, header.Length, false, timeout.Token).AsTask();
        calls.Add(read);
        try
        {
            while (calls.Count > 1 && !read.IsCompleted)
            {
                var finished = await Task.WhenAny(calls).ConfigureAwait(false);
                if (finished == read)
                    break;
                if (finished.IsFaulted || finished.IsCanceled)
                    break;
                _ = calls.Remove(finished);
            }

            timeout.CancelAfter(PeerFrames.IdleTimeout);
        }
        finally
        {
            _ = calls.Remove(read);
        }

        var count = await read.ConfigureAwait(false);
        return count switch
        {
            0 => false,
            _ when count == header.Length => true,
            _ => throw new EndOfStreamException("Truncated peer request header."),
        };
    }

    private static void ReturnFrameBuffers(byte[] metadata, byte[] body, bool extended)
    {
        if (!extended)
            ArrayPool<byte>.Shared.Return(body, true);
        ArrayPool<byte>.Shared.Return(metadata, true);
    }

    private async Task<BinaryResponse?> DispatchAsync(
        SslStream stream,
        PeerFrames.Request frame,
        byte[] meta,
        ReadOnlyMemory<byte> body,
        (X509Certificate2 Certificate, string Peer) identity,
        ServerDeadlineBudget? deadlineBudget,
        CancellationToken cancellationToken)
    {
        var (certificate, peer) = identity;
        if (frame.Operation == PeerOperation.Ping)
            return new BinaryResponse(body.IsEmpty ? FrameStatus.Ok : FrameStatus.InvalidArgument);
        var (fullPath, ownerOperation) = PeerProtocol.Route(frame.Operation);
        if (fullPath == null)
            return new BinaryResponse(FrameStatus.Unimplemented);
        var parent = ReadTraceParent(in frame, meta);
        var state = frame.State == 0 ? null : PeerFrames.Text.GetString(meta, frame.Fingerprint + frame.Parent, frame.State);
        if (ownerOperation is { } operation)
        {
            EnsureAgreement(in frame, meta, peer);
            var call = new CacheRequestContext { Path = fullPath, RequestAborted = cancellationToken, TraceParent = parent, TraceState = state };
            var request = new CacheRequestDispatcher.Request(call, deadlineBudget, Task.CompletedTask, true);
            return await _services.Require<CacheRequestDispatcher>().ExecuteOwnerAsync(frame.Operation, operation, body, in request).ConfigureAwait(false);
        }

        if (!_replication)
            return new BinaryResponse(FrameStatus.Unimplemented);
        if (frame.Operation == PeerOperation.RespForward)
            return await ForwardAsync(stream, peer, body, meta.AsMemory(0, 1), deadlineBudget, cancellationToken).ConfigureAwait(false);
        if (frame.Operation == PeerOperation.RangeRetirement)
            return await RetirementAsync(peer, body, cancellationToken).ConfigureAwait(false);
        if (frame.Operation == PeerOperation.RangeLeadership)
            return await LeadershipAsync(peer, body, cancellationToken).ConfigureAwait(false);
        if (frame.Operation == PeerOperation.RangeObservation)
            return Observe(peer, body, cancellationToken);
        if (frame.Operation == PeerOperation.RangeGrant)
            return await GrantAsync(peer, body, cancellationToken).ConfigureAwait(false);
        if (frame.Operation == PeerOperation.RangeGeometry)
            return await GeometryAsync(peer, body, cancellationToken).ConfigureAwait(false);
        if (frame.Operation == PeerOperation.RangeHandoff)
            return await HandoffAsync(peer, body, cancellationToken).ConfigureAwait(false);

        var context = new PeerCallContext { ClientCertificate = certificate, InternalListener = true, LocalPort = _port, RequestAborted = cancellationToken };
        using var activity = ServerCallCorrelation.StartActivity(fullPath, parent, state);
        var response = await ReplicationDispatch.DispatchAsync(frame.Operation, body, context, _services.Require<SquirixReplicationServiceAdapter>()).ConfigureAwait(false);
        var correlation = _services.Require<ServerCallCorrelation>();
        correlation.LogResult(correlation.CreateLogScope(fullPath, activity), response.Status);
        return response;
    }

    private void EnsureAgreement(in PeerFrames.Request frame, byte[] meta, string peer)
    {
        var agreement = _services.Require<RingAgreement>();
        if (frame.FingerprintIsDigest)
            agreement.EnsureInboundDigestAgreement(meta.AsSpan(0, frame.Fingerprint), peer);
        else
            agreement.EnsureInboundAgreement(frame.Fingerprint == 0 ? null : PeerFrames.Text.GetString(meta, 0, frame.Fingerprint), peer);
    }

    private async Task<BinaryResponse?> ExecuteAsync(
        SslStream stream,
        PeerFrames.Request frame,
        byte[] meta,
        ReadOnlyMemory<byte> body,
        (X509Certificate2 Certificate, string Peer) identity,
        ServerDeadlineBudget? deadlineBudget,
        CancellationToken token)
    {
        try
        {
            token.ThrowIfCancellationRequested();
            return await DispatchAsync(stream, frame, meta, body, identity, deadlineBudget, token).ConfigureAwait(false);
        }
        catch (ServerCallException error)
        {
            return new BinaryResponse(error.StatusCode, error.Error);
        }
        catch (SquirixException error)
        {
            return BinaryResponse.FromError(error);
        }
        catch (InvalidDataException)
        {
            return new BinaryResponse(FrameStatus.InvalidArgument);
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            return new BinaryResponse(FrameStatus.DeadlineExceeded);
        }
    }

    private async ValueTask<BinaryResponse?> ForwardAsync(
        SslStream stream,
        string peer,
        ReadOnlyMemory<byte> body,
        Memory<byte> probe,
        ServerDeadlineBudget? deadlineBudget,
        CancellationToken cancellationToken)
    {
        if (_services.Find<RespPeerDispatch>() is not { } dispatch)
            return new BinaryResponse(FrameStatus.Unimplemented);
        if (deadlineBudget == null)
            return new BinaryResponse(FrameStatus.InvalidArgument);

        var input = RespForwardFrame.Parser.ParseFrom(body.Span);
        var output = await RespPeerRequest.ExecuteAsync(stream, peer, input, dispatch, probe, cancellationToken).ConfigureAwait(false);
        return output == null ? null : new BinaryResponse(FrameStatus.Ok, output);
    }

    private async ValueTask<BinaryResponse> GeometryAsync(string peer, ReadOnlyMemory<byte> body, CancellationToken cancellationToken)
    {
        if (_services.Find<IRangeHandoffHandler>() is not IRangeGeometryHandler handler)
            return new BinaryResponse(FrameStatus.Unimplemented);

        var input = RangeGeometryFrame.Parser.ParseFrom(body.Span);
        var output = await handler.ExecuteGeometryAsync(peer, input, cancellationToken).ConfigureAwait(false);
        return output == null ? new BinaryResponse(FrameStatus.Unavailable) : new BinaryResponse(FrameStatus.Ok, output);
    }

    private async ValueTask<BinaryResponse> GrantAsync(string peer, ReadOnlyMemory<byte> body, CancellationToken cancellationToken)
    {
        if (_services.Find<IRangeHandoffHandler>() is not IRangeGrantHandler handler)
            return new BinaryResponse(FrameStatus.Unimplemented);

        var input = RangeGrantFrame.Parser.ParseFrom(body.Span);
        var output = await handler.ExecuteGrantAsync(peer, input, cancellationToken).ConfigureAwait(false);
        return output == null ? new BinaryResponse(FrameStatus.Unavailable) : new BinaryResponse(FrameStatus.Ok, output);
    }

    private async Task<BinaryResponse> HandoffAsync(string peer, ReadOnlyMemory<byte> body, CancellationToken token)
    {
        var handler = _services.Find<IRangeHandoffHandler>();
        if (handler == null)
            return new BinaryResponse(FrameStatus.Unimplemented);

        var request = RangePeerFrame.Parser.ParseFrom(body.Span);
        var reply = await handler.ExecuteRangeAsync(peer, request, token).ConfigureAwait(false);
        return reply == null ? new BinaryResponse(FrameStatus.Unavailable) : new BinaryResponse(FrameStatus.Ok, reply);
    }

    private async ValueTask<BinaryResponse> LeadershipAsync(string peer, ReadOnlyMemory<byte> body, CancellationToken cancellationToken)
    {
        if (_services.Find<IRangeHandoffHandler>() is not IRangeLeadershipHandler handler)
            return new BinaryResponse(FrameStatus.Unimplemented);

        var input = RangeLeadershipFrame.Parser.ParseFrom(body.Span);
        var output = await handler.ExecuteLeadershipAsync(peer, input, cancellationToken).ConfigureAwait(false);
        return output == null ? new BinaryResponse(FrameStatus.Unavailable) : new BinaryResponse(FrameStatus.Ok, output);
    }

    private BinaryResponse Observe(string peer, ReadOnlyMemory<byte> body, CancellationToken cancellationToken)
    {
        if (_services.Find<IRangeObservationPeer>() is not { } handler)
            return new BinaryResponse(FrameStatus.Unimplemented);

        var input = RangeObservationFrame.Parser.ParseFrom(body.Span);
        if (!input.Payload.IsEmpty)
            return new BinaryResponse(FrameStatus.InvalidArgument);
        var output = handler.Observe(peer, input, cancellationToken);
        return output == null ? new BinaryResponse(FrameStatus.Unavailable) : new BinaryResponse(FrameStatus.Ok, output);
    }

    private async Task ProcessAsync(Connection connection, PeerFrames.Request frame, TaskCompletionSource<bool> consumed, bool extended)
    {
        var (stream, certificate, writer, stopped, reading) = connection;
        var abort = stopped.Token;
        var clock = _services.Require<TimeProvider>();
        TimeSpan? budget = frame.Budget < 0 ? null : TimeSpan.FromTicks(frame.Budget);
        ServerDeadlineBudget? deadlineBudget = budget is { } time ? new ServerDeadlineBudget(clock, time, clock.GetTimestamp()) : null;
        using var deadline = new TimedCancellation(budget ?? Timeout.InfiniteTimeSpan, clock, abort);

        // After decoding metadata, RESP borrows its first byte until the disconnect watcher has stopped.
        var meta = ArrayPool<byte>.Shared.Rent(frame.Operation == PeerOperation.RespForward ? Math.Max(1, frame.Metadata) : frame.Metadata);
        var body = extended ? GC.AllocateUninitializedArray<byte>(frame.Body) : ArrayPool<byte>.Shared.Rent(frame.Body);
        try
        {
            using (var receiving = CancellationTokenSource.CreateLinkedTokenSource(deadline.Token, reading))
            {
                receiving.CancelAfter(FrameReceiveTimeout);
                await stream.ReadExactlyAsync(meta.AsMemory(0, frame.Metadata), receiving.Token).ConfigureAwait(false);
                await stream.ReadExactlyAsync(body.AsMemory(0, frame.Body), receiving.Token).ConfigureAwait(false);
            }

            if (!_verifier.TryVerify(certificate, out var peer))
                return;

            // RESP delegation watches for disconnects until admission completes. Give it exclusive read access.
            if (frame.Operation != PeerOperation.RespForward)
                consumed.SetResult(true);
            var reply = await ExecuteAsync(stream, frame, meta, body.AsMemory(0, frame.Body), (certificate, peer), deadlineBudget, deadline.Token).ConfigureAwait(false);
            if (reply == null)
                return;
            _ = consumed.TrySetResult(true);
            await writer.WaitAsync(abort).ConfigureAwait(false);
            try
            {
                await WriteAsync(stream, reply.Value, TimeProvider.System, abort, frame.Id).ConfigureAwait(false);
            }
            catch
            {
                // A partial frame makes the stream unusable for every queued writer.
                await stopped.CancelAsync().ConfigureAwait(false);
                throw;
            }
            finally
            {
                writer.Release();
            }
        }
        finally
        {
            ReturnFrameBuffers(meta, body, extended);
        }
    }

    private async Task ReceiveAsync(Connection connection, Memory<byte> header, PeerFrames.Request frame, TaskCompletionSource<bool> consumed)
    {
        LargeCacheRequests? admission = null;
        try
        {
            if (frame.Body == Frames.ExtendedSize)
            {
                using var extension = new TimedCancellation(PeerFrames.IdleTimeout, TimeProvider.System, connection.Reading);
                await connection.Stream.ReadExactlyAsync(header[..sizeof(int)], extension.Token).ConfigureAwait(false);
                frame = frame with { Body = Frames.ReadExtendedSize(header.Span) };
                var limits = _services.Require<LargeCacheRequests>();
                if (!limits.TryReservePeerFrame(frame.Body))
                    return;
                admission = limits;
            }

            await ProcessAsync(connection, frame, consumed, admission != null).ConfigureAwait(false);
        }
        catch
        {
            if (!connection.Reading.IsCancellationRequested)
                await connection.Stopped.CancelAsync().ConfigureAwait(false);
            throw;
        }
        finally
        {
            admission?.ReleasePeerFrame(frame.Body);
            _ = consumed.TrySetResult(false);
        }
    }

    private async ValueTask<BinaryResponse> RetirementAsync(string peer, ReadOnlyMemory<byte> body, CancellationToken cancellationToken)
    {
        if (_services.Find<IRangeHandoffHandler>() is not IRangeRetirementHandler handler)
            return new BinaryResponse(FrameStatus.Unimplemented);

        var input = RangeRetirementFrame.Parser.ParseFrom(body.Span);
        var output = await handler.ExecuteRetirementAsync(peer, input, cancellationToken).ConfigureAwait(false);
        return output == null ? new BinaryResponse(FrameStatus.Unavailable) : new BinaryResponse(FrameStatus.Ok, output);
    }

    private sealed record Connection(SslStream Stream, X509Certificate2 Certificate, AsyncSemaphore Writer, CancellationTokenSource Stopped, CancellationToken Reading);
}
