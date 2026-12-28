using System;
using System.Buffers;
using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Cryptography.X509Certificates;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Transport;
using Squirix.Server.Networking.Scurry;

namespace Squirix.ChaosTests.Support;

/// <summary>Verifies that the normal peer transport authorizes the candidate.</summary>
internal static class CatalogPeerProbe
{
    internal static async Task DiscardAdmissionReplyAsync(
        (string NodeId, Uri Address) seed,
        (MtlsCertificate Material, PeerHandshakeVerifier Verifier) trust,
        CatalogJoinRequest request,
        Func<CancellationToken, Task> observeCommitted,
        CancellationToken token)
    {
        var address = seed.Address;
        using var socket = new Socket(SocketType.Stream, ProtocolType.Tcp);
        await socket.ConnectAsync(new DnsEndPoint(address.IdnHost, address.Port), token);
        await using var stream = new SslStream(new NetworkStream(socket, false));
        var tls = PeerClientTls.Create(
            address.IdnHost,
            trust.Material,
            CatalogJoinWire.Protocol,
            (_, presented, _, _) => presented is X509Certificate2 certificate && trust.Verifier.VerifyExpectedPeer(certificate, seed.NodeId));
        await stream.AuthenticateAsClientAsync(tls, token);
        if (stream.NegotiatedApplicationProtocol != CatalogJoinWire.Protocol)
            throw new InvalidOperationException("The selected seed did not negotiate catalog admission.");

        await CatalogJoinWire.WriteRequestAsync(stream, request, token);
        await observeCommitted(token);

        // Close the connection without receiving an application-level confirmation.
        socket.LingerState = new LingerOption(true, 0);
    }

    internal static async Task<bool> RespondsToPeerPingAsync(
        (string NodeId, Uri Address) seed,
        MtlsCertificate material,
        PeerHandshakeVerifier verifier,
        CancellationToken cancellationToken)
    {
        var address = seed.Address;
        using var socket = new Socket(SocketType.Stream, ProtocolType.Tcp);
        await socket.ConnectAsync(new DnsEndPoint(address.IdnHost, address.Port), cancellationToken);
        await using var stream = new SslStream(new NetworkStream(socket, false));
        await stream.AuthenticateAsClientAsync(NativePeerClient.CreateTlsOptions(address.IdnHost, seed.NodeId, material, verifier), cancellationToken);
        using var owner = MemoryPool<byte>.Shared.Rent(PeerFrames.RequestBytes);
        var request = owner.Memory[..PeerFrames.RequestBytes];
        var ping = new PeerFrames.Request(0, TimeSpan.FromSeconds(5).Ticks, PeerOperation.Ping, 0, 0, 0);
        PeerFrames.WriteRequest(request.Span, in ping);
        await stream.WriteAsync(request, cancellationToken);
        var reply = owner.Memory[..PeerFrames.ReplyBytes];
        return await stream.ReadAtLeastAsync(reply, reply.Length, false, cancellationToken) == reply.Length;
    }
}
