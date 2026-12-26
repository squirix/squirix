using System;
using System.Buffers.Binary;
using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Runtime.CompilerServices;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Internal.Cluster.Transport;
using Squirix.Networking.Scurry;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;

namespace Squirix.UnitTests.Cluster;

internal static class BinaryCompletionPeer
{
    internal static readonly LifetimeOperation<GetDistributedAsyncRequest, GetDistributedAsyncResponse> ReadLifetime = new(
        BinaryOperation.GetDistributed,
        new GetDistributedAsyncRequest { CacheName = "default", Key = "read" },
        new GetDistributedAsyncResponse(),
        new GetDistributedAsyncResponse { Found = true, Value = Encoding.UTF8.GetBytes("cached") },
        static (peer, request, options) => peer.GetDistributedAsync(request, in options).AsTask(),
        false);

    internal static readonly LifetimeOperation<RemoveAsyncRequest, RemoveAsyncResponse> MutationLifetime = new(
        BinaryOperation.Remove,
        new RemoveAsyncRequest { CacheName = "default", Key = "mutation" },
        new RemoveAsyncResponse(),
        new RemoveAsyncResponse { Removed = true },
        static (peer, request, options) => peer.RemoveAsync(request, in options).AsTask(),
        true);

    internal static async Task WithPeerAsync(
        Func<BinaryCacheClient, SslStream, CancellationToken, Task> scenario,
        CancellationToken cancellationToken,
        bool replay = false,
        bool legacy = false)
    {
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeout.CancelAfter(TimeSpan.FromSeconds(20));
        var token = timeout.Token;
        using var key = RSA.Create(2048);
        var request = new CertificateRequest("CN=localhost", key, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
        using var ephemeral = request.CreateSelfSigned(DateTimeOffset.UtcNow.AddMinutes(-1), DateTimeOffset.UtcNow.AddMinutes(20));
        using var certificate = X509CertificateLoader.LoadPkcs12(ephemeral.Export(X509ContentType.Pfx), null, X509KeyStorageFlags.Exportable);
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        if (listener.LocalEndpoint is not IPEndPoint endpoint)
            throw new InvalidOperationException("The TLS listener has no IP endpoint.");

        var uri = new UriBuilder(Uri.UriSchemeHttps, "localhost", endpoint.Port).Uri;
        var thumbprint = certificate.Thumbprint;
        var tls = new SslClientAuthenticationOptions
        {
            RemoteCertificateValidationCallback = (_, remote, _, _) => string.Equals(remote?.GetCertHashString(), thumbprint, StringComparison.Ordinal),
        };
        await using var client = new BinaryCacheClient(uri, null, tls);
        var connecting = client.ConnectAsync(token);
        if (legacy)
        {
            using var firstSocket = await listener.AcceptTcpClientAsync(token);
            await using var firstStream = new SslStream(firstSocket.GetStream());
            await NegotiateAsync(firstStream, certificate, Frames.Rejected, token);
        }

        using var socket = await listener.AcceptTcpClientAsync(token);
        await using var stream = new SslStream(socket.GetStream());
        await NegotiateAsync(stream, certificate, replay ? Frames.AcceptedWithMutationReplay : Frames.Accepted, token);
        await connecting;
        await scenario(client, stream, token);
    }

    internal static async Task<int> ReadRequestAsync(SslStream stream, BinaryOperation operation, WireMessage expected, CancellationToken token)
    {
        var header = GC.AllocateUninitializedArray<byte>(Frames.RequestBytes);
        await stream.ReadExactlyAsync(header, token);
        var (id, size, control) = Frames.ReadRequest(header);
        _ = await Assert.That(Frames.ReadOperationId(control)).IsEqualTo(Unsafe.BitCast<BinaryOperation, int>(operation));
        var body = GC.AllocateUninitializedArray<byte>(size);
        await stream.ReadExactlyAsync(body, token);
        var payload = (control & Frames.TracedRequest) == 0 ? body : BinaryTracedRequest.Parser.ParseFrom(body).Payload;
        _ = await Assert.That(payload.Span.SequenceEqual(expected.ToByteArray())).IsTrue();
        return id;
    }

    internal static ValueTask ReplyAsync(SslStream stream, int id, WireMessage reply, CancellationToken token)
    {
        var size = reply.CalculateSize();
        var frame = GC.AllocateUninitializedArray<byte>(Frames.ReplyBytes + size);
        Frames.WriteReplyMessage(frame, id, size, 0, reply);
        return stream.WriteAsync(frame, token);
    }

    private static async Task NegotiateAsync(SslStream stream, X509Certificate2 certificate, byte response, CancellationToken token)
    {
        await stream.AuthenticateAsServerAsync(new SslServerAuthenticationOptions { ServerCertificate = certificate }, token);
        var preface = GC.AllocateUninitializedArray<byte>(Frames.PrefaceBytes);
        await stream.ReadExactlyAsync(preface, token);
        _ = await Assert.That(BinaryPrimitives.ReadUInt32BigEndian(preface)).IsEqualTo(Frames.Preface);
        preface[0] = response;
        await stream.WriteAsync(preface.AsMemory(0, 1), token);
    }

    internal sealed record LifetimeOperation<TRequest, TResponse>(
        BinaryOperation Code,
        TRequest Request,
        TResponse LateReply,
        TResponse Reply,
        Func<BinaryCacheClient, TRequest, BinaryCallOptions, Task<TResponse>> Send,
        bool UnknownOnDeadline);
}
