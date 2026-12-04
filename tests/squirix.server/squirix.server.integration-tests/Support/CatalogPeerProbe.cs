using System;
using System.Buffers;
using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Transport;

namespace Squirix.Server.IntegrationTests.Support;

/// <summary>Verifies that the normal peer transport authorizes the candidate.</summary>
internal static class CatalogPeerProbe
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
}
