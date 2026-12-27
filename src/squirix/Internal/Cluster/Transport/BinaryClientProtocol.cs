using System;
using System.Buffers;
using System.Buffers.Binary;
using System.Diagnostics;
using System.IO;
using System.Net.Security;
using System.Net.Sockets;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Security.Cryptography.X509Certificates;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Internal.Cluster.Reliability;
using Squirix.Networking.Scurry;
using Squirix.Transport;
using Squirix.Transport.Wire;

namespace Squirix.Internal.Cluster.Transport;

internal static class BinaryClientProtocol
{
    internal static bool CanReadLargeLookupReply(IWireParser parser, int status) =>
        status == 0 && (ReferenceEquals(parser, GetDistributedAsyncResponse.Parser) || ReferenceEquals(parser, GetValueAsyncResponse.Parser));

    internal static BinaryClientRequest Capture(BinaryOperation operation, WireMessage request, bool supportsMutationReplay, ClusterDirectHint? direct = null)
    {
        // Freeze call-specific trace and mutation identity before handing the immutable request to the writer.
        // A new gateway attempt reads the current value. A renewal receipt cannot replay the original bytes.
        // Direct redirects and explicitly identified requests must retain their original identity.
        var mutationOperationId = direct == null && supportsMutationReplay && request is GetDistributedAsyncRequest { OperationId.Length: 0 }
            ? RpcOperationIdentity.New()
            : PrepareMutationIdentity(request, supportsMutationReplay);
        if (direct is { } hint)
        {
            request = new ClusterDirectCall { Operation = operation, Hint = hint, PayloadMessage = request };
            operation = BinaryOperation.ClusterCall;
        }

        var control = Unsafe.BitCast<BinaryOperation, int>(operation) << 16;
        if (Activity.Current is not { IdFormat: ActivityIdFormat.W3C } activity)
            return new BinaryClientRequest(control, request, -1, mutationOperationId, 0, false);
        var state = activity.TraceStateString;
        var parent = activity.Context;
        request = BinaryTracedRequest.Create(in parent, state is { Length: <= Frames.MaxTraceStateLength } ? state : string.Empty, request);
        control |= Frames.TracedRequest;
        return new BinaryClientRequest(control, request, -1, mutationOperationId, 0, false);
    }

    internal static async Task<(TcpClient Socket, Stream Stream, bool Replay, bool Extended)> ConnectAsync(
        Uri endpoint,
        Func<CancellationToken, ValueTask<string>>? provider,
        SslClientAuthenticationOptions? tlsOptions,
        CancellationToken token,
        SessionIdentity? identity = null)
    {
        try
        {
            return await ConnectAsync(endpoint, provider, tlsOptions, true, identity, token).ConfigureAwait(false);
        }
        catch (ConnectionRejectedException exception) when (exception.PrefaceRejected)
        {
            return await ConnectAsync(endpoint, provider, tlsOptions, false, identity, token).ConfigureAwait(false);
        }
    }

    internal static SetDistributedAsyncRequest CreateSetRequest(string cacheName, string key, byte[] ownedValue, long? expiresAtUnixMs, long? ttlTicks, long? slidingTicks)
    {
        var request = new SetDistributedAsyncRequest
        {
            CacheName = cacheName,
            Key = key,
            Value = ownedValue,
        };
        if (expiresAtUnixMs is { } cap)
            request.ExpiresAtUnixMs = cap;
        if (ttlTicks is { } ttl)
            request.TtlTicks = ttl;
        if (slidingTicks is { } interval)
            request.SlidingTicks = interval;

        return request;
    }

    internal static bool IsOutcomeUnconfirmed(SquirixTransportException? failure) => failure == null ||
                                                                                     (failure.StatusCode is CacheTransportStatusCode.Unavailable
                                                                                          or CacheTransportStatusCode.DeadlineExceeded or CacheTransportStatusCode.Cancelled
                                                                                          or CacheTransportStatusCode.Internal &&
                                                                                      !string.Equals(
                                                                                          failure.Status.Detail,
                                                                                          Frames.OwnerUnreachableDetail,
                                                                                          StringComparison.Ordinal) &&
                                                                                      failure.Status is { IsClockRefusal: false, IsAuthorityRefusal: false } &&
                                                                                      !string.Equals(
                                                                                          failure.Status.Detail,
                                                                                          ClusterNativeRedirect.Retry,
                                                                                          StringComparison.Ordinal) &&
                                                                                      !string.Equals(
                                                                                          failure.Status.Detail,
                                                                                          ClusterNativeRedirect.RouteUnavailable,
                                                                                          StringComparison.Ordinal));

    internal static BinaryClientReply ParseReply(IWireParser parser, int status, ReadOnlySpan<byte> body) =>
        status == 0 ? new BinaryClientReply(parser.ParseFrom(body), null) : new BinaryClientReply(null, ReadFailure(status, body));

    internal static string? PrepareMutationIdentity(WireMessage request, bool supportsMutationReplay)
    {
        if (request is not CacheMutationRequest mutation)
            return null;
        if (!supportsMutationReplay)
            return string.Empty;

        if (mutation.OperationId.Length == 0)
            mutation.OperationId = RpcOperationIdentity.New();
        return mutation.OperationId;
    }

    internal static BinaryClientRequest PrepareRequest(
        BinaryOperation operation,
        WireMessage request,
        bool supportsMutationReplay,
        bool supportsExtendedFrames = true,
        byte[]? capture = null,
        ClusterDirectHint? direct = null)
    {
        var captured = Capture(operation, request, supportsMutationReplay, direct);
        return captured.Measure(supportsExtendedFrames, capture, capture);
    }

    internal static BinaryClientReply ReadBlockingReply(Stream stream, IWireParser? parser, int status, int size, byte[] scratch, ReadOnlySpan<byte> prefix = default)
    {
        if (parser == null)
        {
            size -= prefix.Length;
            while (size != 0)
            {
                var length = Math.Min(size, scratch.Length);
                stream.ReadExactly(scratch.AsSpan(0, length));
                size -= length;
            }

            return default;
        }

        if (size > scratch.Length && HasOwnedDistributedPayload(parser, status))
        {
            if (prefix.IsEmpty)
            {
                stream.ReadExactly(scratch.AsSpan(0, 1));
                prefix = scratch.AsSpan(0, 1);
            }

            var found = DecodeDistributedFlag(prefix[0]);
            var payload = GC.AllocateUninitializedArray<byte>(size - 1);
            var bufferedPayload = prefix[1..];
            bufferedPayload.CopyTo(payload);
            stream.ReadExactly(payload.AsSpan(bufferedPayload.Length));
            return new BinaryClientReply(GetDistributedAsyncResponse.FromOwnedPayload(found, payload), null);
        }

        var body = size <= scratch.Length ? scratch : ArrayPool<byte>.Shared.Rent(size);
        try
        {
            prefix.CopyTo(body);
            stream.ReadExactly(body.AsSpan(prefix.Length, size - prefix.Length));
            return ParseReply(parser, status, body.AsSpan(0, size));
        }
        finally
        {
            if (!ReferenceEquals(body, scratch))
                ArrayPool<byte>.Shared.Return(body);
        }
    }

    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    internal static async ValueTask<BinaryClientReply> ReadLargeLookupReplyAsync(
        Stream stream,
        IWireParser parser,
        int size,
        byte[] scratch,
        CancellationToken cancellationToken,
        ReadOnlyMemory<byte> prefix = default)
    {
        if (prefix.IsEmpty)
        {
            await stream.ReadExactlyAsync(scratch.AsMemory(0, 1), cancellationToken).ConfigureAwait(false);
            prefix = scratch.AsMemory(0, 1);
        }

        var flags = prefix.Span[0];
        var distributed = ReferenceEquals(parser, GetDistributedAsyncResponse.Parser);
        if (distributed || GetValueAsyncResponse.HasRawPayload(flags))
        {
            var found = distributed && DecodeDistributedFlag(flags);
            var payload = GC.AllocateUninitializedArray<byte>(size - 1);
            var received = prefix[1..];
            received.CopyTo(payload);
            await stream.ReadExactlyAsync(payload.AsMemory(received.Length), cancellationToken).ConfigureAwait(false);
            WireMessage response = distributed ? GetDistributedAsyncResponse.FromOwnedPayload(found, payload) : GetValueAsyncResponse.FromOwnedRawPayload(flags, payload);
            return new BinaryClientReply(response, null);
        }

        var body = ArrayPool<byte>.Shared.Rent(size);
        try
        {
            prefix.CopyTo(body);
            await stream.ReadExactlyAsync(body.AsMemory(prefix.Length, size - prefix.Length), cancellationToken).ConfigureAwait(false);
            return ParseReply(parser, 0, body.AsSpan(0, size));
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(body);
        }
    }

    internal static async ValueTask<BinaryClientReply> ReadPartialReplyAsync(
        Stream stream,
        IWireParser parser,
        int status,
        int size,
        byte[] scratch,
        ReadOnlyMemory<byte> prefix,
        CancellationToken cancellationToken)
    {
        if (CanReadLargeLookupReply(parser, status))
            return await ReadLargeLookupReplyAsync(stream, parser, size, scratch, cancellationToken, prefix).ConfigureAwait(false);

        var body = ArrayPool<byte>.Shared.Rent(size);
        try
        {
            prefix.CopyTo(body);
            await stream.ReadExactlyAsync(body.AsMemory(prefix.Length, size - prefix.Length), cancellationToken).ConfigureAwait(false);
            return ParseReply(parser, status, body.AsSpan(0, size));
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(body);
        }
    }

    internal static bool RequiresConfirmedOutcome(BinaryOperation operation, bool supportsReplay, bool clusterDirect)
    {
        // A direct distributed read can commit a sliding renewal. Standalone reads keep their ordinary timeout.
        return operation == BinaryOperation.GetDistributed
            ? clusterDirect
            : (!supportsReplay || clusterDirect) && operation is not (BinaryOperation.GetEntry or BinaryOperation.GetValue or BinaryOperation.GetExpiration
                or BinaryOperation.ClusterTopology or BinaryOperation.ClusterScan);
    }

    internal static SquirixTransportException UnknownOutcome(Exception? cause = null) =>
        new(new CallStatus(CacheTransportStatusCode.Unavailable, CommitOutcomeUnknownDetail.Value, cause));

    private static async Task<(TcpClient Socket, Stream Stream, bool Replay, bool Extended)> ConnectAsync(
        Uri endpoint,
        Func<CancellationToken, ValueTask<string>>? provider,
        SslClientAuthenticationOptions? tlsOptions,
        bool extended,
        SessionIdentity? identity,
        CancellationToken token)
    {
        var socket = new TcpClient { NoDelay = true };
        Stream? stream = null;
        try
        {
            await socket.ConnectAsync(endpoint.IdnHost, endpoint.Port, token).ConfigureAwait(false);
            stream = socket.GetStream();
            if (string.Equals(endpoint.Scheme, Uri.UriSchemeHttps, StringComparison.Ordinal))
            {
                var tls = new SslStream(stream);
                stream = tls;
                await tls.AuthenticateAsClientAsync(CreateTlsOptions(endpoint, tlsOptions), token).ConfigureAwait(false);
            }

            var supportsMutationReplay = await NegotiateAsync(stream, provider, extended, identity, token).ConfigureAwait(false);
            return (socket, stream, supportsMutationReplay, extended);
        }
        catch
        {
            if (stream != null)
                await stream.DisposeAsync().ConfigureAwait(false);
            socket.Dispose();
            throw;
        }
    }

    private static SslClientAuthenticationOptions CreateTlsOptions(Uri endpoint, SslClientAuthenticationOptions? tlsOptions)
    {
        return new SslClientAuthenticationOptions
        {
            TargetHost = endpoint.IdnHost,
            RemoteCertificateValidationCallback = tlsOptions?.RemoteCertificateValidationCallback,
            CertificateRevocationCheckMode = tlsOptions?.CertificateRevocationCheckMode ?? X509RevocationMode.NoCheck,
        };
    }

    private static bool DecodeDistributedFlag(byte flag) => flag switch
    {
        0 => false,
        1 => true,
        _ => throw new InvalidDataException("Malformed binary message."),
    };

    private static bool HasOwnedDistributedPayload(IWireParser parser, int status) => status == 0 && ReferenceEquals(parser, GetDistributedAsyncResponse.Parser);

    private static async Task<bool> NegotiateAsync(Stream tls, Func<CancellationToken, ValueTask<string>>? provider, bool extended, SessionIdentity? identity, CancellationToken token)
    {
        var preface = ArrayPool<byte>.Shared.Rent(Frames.ClusterIdBytes);
        try
        {
            BinaryPrimitives.WriteUInt32BigEndian(preface, Frames.Preface);
            const byte extendedBearerCredentials = Frames.ExtendedMode | 1;
            const byte legacyAnonymous = 0;
            var anonymous = extended ? Frames.ExtendedMode : legacyAnonymous;
            const byte legacyBearer = 1;
            var bearer = extended ? extendedBearerCredentials : legacyBearer;
            preface[4] = provider == null ? anonymous : bearer;
            await tls.WriteAsync(preface.AsMemory(0, Frames.PrefaceBytes), token).ConfigureAwait(false);
            await tls.ReadExactlyAsync(preface.AsMemory(0, 1), token).ConfigureAwait(false);
            var replay = SupportsMutationReplay(preface[0] & ~Frames.ClusterMode);
            var id = Guid.Empty;
            if ((preface[0] & Frames.ClusterMode) != 0)
            {
                if (tls is not SslStream)
                    throw new SquirixTransportException(new CallStatus(CacheTransportStatusCode.FailedPrecondition, "Native cluster discovery requires HTTPS endpoints."));

                await tls.ReadExactlyAsync(preface.AsMemory(0, Frames.ClusterIdBytes), token).ConfigureAwait(false);
                id = new Guid(preface.AsSpan(0, Frames.ClusterIdBytes), true);
                if (id == Guid.Empty)
                    throw new SquirixTransportException(new CallStatus(CacheTransportStatusCode.FailedPrecondition, "Missing cluster identity."));
            }

            identity?.Validate(id, false);
            if (provider != null)
                _ = await ConnectionAuthentication.AuthenticateAsync(tls, provider, token).ConfigureAwait(false);
            identity?.Validate(id, true);
            return replay;
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(preface);
        }
    }

    private static SquirixTransportException ReadFailure(int status, ReadOnlySpan<byte> body)
    {
        var error = BinaryCallError.Parser.ParseFrom(body);
        var code = Unsafe.BitCast<int, CacheTransportStatusCode>(status);
        foreach (var trailer in CollectionsMarshal.AsSpan(error.Trailers))
        {
            if (string.Equals(trailer.Key, Frames.ErrorCodeTrailer, StringComparison.Ordinal) && string.Equals(trailer.Text, Frames.PayloadTooLargeCode, StringComparison.Ordinal))
                return new SquirixTransportException(new CallStatus(code, error.Detail, PayloadTooLarge: true));

            if (code == CacheTransportStatusCode.FailedPrecondition && trailer.ValueCase == BinaryCallError.Types.Trailer.ValueOneofCase.Binary &&
                string.Equals(error.Detail, ClusterNativeRedirect.Detail, StringComparison.Ordinal) &&
                string.Equals(trailer.Key, ClusterNativeRedirect.Trailer, StringComparison.Ordinal))
            {
                try
                {
                    var redirect = ClusterNativeRedirect.Parser.ParseBorrowed(trailer.Binary);
                    return new SquirixTransportException(new CallStatus(code, error.Detail, Redirect: redirect));
                }
                catch (InvalidDataException)
                {
                    return new SquirixTransportException(new CallStatus(CacheTransportStatusCode.DataLoss, "Invalid native range redirect."));
                }
            }
        }

        return new SquirixTransportException(new CallStatus(code, error.Detail));
    }

    private static bool SupportsMutationReplay(int preface) => preface switch
    {
        Frames.Accepted => false,
        Frames.AcceptedWithMutationReplay => true,
        Frames.Rejected => throw new ConnectionRejectedException { PrefaceRejected = true },
        _ => throw new SquirixTransportException(new CallStatus(CacheTransportStatusCode.FailedPrecondition, "The endpoint does not speak the Squirix cache protocol.")),
    };
}
