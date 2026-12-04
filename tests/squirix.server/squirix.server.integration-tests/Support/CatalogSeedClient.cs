using System;
using System.Buffers;
using System.IO;
using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Transport;

namespace Squirix.Server.IntegrationTests.Support;

/// <summary>Contacts one authenticated seed using the restricted admission protocol.</summary>
internal static class CatalogSeedClient
{
    internal static async Task<bool> RespondsToPeerPingAsync(
        (string NodeId, Uri Address) seed, MtlsCertificate material, PeerHandshakeVerifier verifier, CancellationToken cancellationToken)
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

    internal static async Task<CatalogJoinReply> JoinAsync(
        (string NodeId, Uri Address) seed,
        CatalogJoinRequest request,
        MtlsCertificate material,
        PeerHandshakeVerifier verifier,
        CancellationToken cancellationToken)
    {
        var address = seed.Address;
        using var socket = new Socket(SocketType.Stream, ProtocolType.Tcp);
        await socket.ConnectAsync(new DnsEndPoint(address.IdnHost, address.Port), cancellationToken);
        await using var stream = new SslStream(new NetworkStream(socket, false));
        var tls = NativePeerClient.CreateTlsOptions(address.IdnHost, seed.NodeId, material, verifier);
        tls.ApplicationProtocols = [CatalogJoinWire.Protocol];
        await stream.AuthenticateAsClientAsync(tls, cancellationToken);
        if (stream.NegotiatedApplicationProtocol != CatalogJoinWire.Protocol)
            throw new InvalidDataException("Seed does not support the catalog admission protocol.");

        await CatalogJoinWire.WriteRequestAsync(stream, request, cancellationToken);
        return await CatalogJoinWire.ReadReplyAsync(stream, cancellationToken);
    }
}
