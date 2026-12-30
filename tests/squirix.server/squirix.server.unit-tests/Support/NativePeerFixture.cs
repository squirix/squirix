using System;
using System.Diagnostics.Metrics;
using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Cryptography.X509Certificates;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Transport;
using Squirix.Server.Networking.Scurry;
using Squirix.Server.Node.Observability;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.TestKit.Mtls;
using Squirix.Server.Utils;

namespace Squirix.Server.UnitTests.Support;

/// <summary>A loopback mTLS peer that reads the same frames the production pool sends.</summary>
internal sealed class NativePeerFixture : IDisposable
{
    internal const string Fingerprint = "00112233445566778899AABBCCDDEEFF00112233445566778899AABBCCDDEEFF";
    internal const string Node = "node-b";
    private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
    private readonly X509Certificate2 _server;
    private readonly PeerHandshakeVerifier _verifier;

    internal NativePeerFixture(string node = Node)
    {
        _server = SharedClusterCertificates.CreateNodeCertificate(node);
        Material = CreateMaterial();
        _verifier = new PeerHandshakeVerifier(Material.PeerChains!, TimeProvider.System, NullLogger.Instance);
        _listener.Start();
    }

    internal SslClientAuthenticationOptions ClientTls => NativePeerClient.CreateTlsOptions("127.0.0.1", Node, Material, _verifier);

    internal IPEndPoint Endpoint => ThrowHelper.Required(_listener.LocalEndpoint as IPEndPoint, "A loopback endpoint is required.");

    internal Meter Meter { get; } = new("Squirix");

    internal MtlsCertificate Material { get; }

    public void Dispose()
    {
        _listener.Dispose();
        IDisposable material = Material;
        material.Dispose();
        _server.Dispose();
        Meter.Dispose();
    }

    internal static Task<SetAsyncResponse> PingAsync(IPeerClient client, CancellationToken cancellationToken) => client.SendAsync(
        PeerOperation.Ping,
        new SetAsyncResponse(),
        SetAsyncResponse.Parser,
        cancellationToken);

    internal static async Task<(PeerOperation Operation, string Fingerprint, int Length)> ReadAsync(SslStream stream, CancellationToken cancellationToken)
    {
        var frame = await ReadFrameAsync(stream, cancellationToken);
        return (frame.Operation, frame.Fingerprint, frame.Length);
    }

    internal static async Task<(PeerOperation Operation, string Fingerprint, int Length, long Id)> ReadFrameAsync(SslStream stream, CancellationToken cancellationToken)
    {
        var (frame, fingerprint, _) = await ReadRequestAsync(stream, cancellationToken);
        return (frame.Operation, fingerprint, frame.Body, frame.Id);
    }

    internal static async Task<(PeerFrames.Request Frame, string Fingerprint, int Bytes)> ReadRequestAsync(SslStream stream, CancellationToken cancellationToken)
    {
        var header = GC.AllocateUninitializedArray<byte>(PeerFrames.RequestBytes);
        await stream.ReadExactlyAsync(header, cancellationToken);
        var frame = PeerFrames.ReadRequest(header);
        var payload = new byte[frame.Metadata + frame.Body];
        await stream.ReadExactlyAsync(payload, cancellationToken);
        var transmitted = frame.FingerprintIsDigest ? Convert.ToHexString(payload.AsSpan(0, frame.Fingerprint)) : PeerFrames.Text.GetString(payload, 0, frame.Fingerprint);
        return (frame, transmitted, header.Length + payload.Length);
    }

    internal static Task ReplyAsync(SslStream stream, CancellationToken cancellationToken) => ReplyAsync(stream, ReadOnlyMemory<byte>.Empty, cancellationToken);

    internal static async Task ReplyAsync(SslStream stream, ReadOnlyMemory<byte> payload, CancellationToken cancellationToken, long id = 1)
    {
        var header = GC.AllocateUninitializedArray<byte>(PeerFrames.ReplyBytes);
        PeerFrames.WriteReply(header, 0, payload.Length, id);
        await stream.WriteAsync(header, cancellationToken);
        if (!payload.IsEmpty)
            await stream.WriteAsync(payload, cancellationToken);
    }

    internal Task<SslStream> AcceptCatalogTlsAsync(CancellationToken cancellationToken) => AcceptTlsAsync(null, CatalogJoinWire.Protocol, cancellationToken);

    internal Task<TcpClient> AcceptTcpAsync(CancellationToken cancellationToken) => _listener.AcceptTcpClientAsync(cancellationToken).AsTask();

    internal Task<SslStream> AcceptTlsAsync(CancellationToken cancellationToken) => AcceptTlsAsync(null, cancellationToken);

    internal Task<SslStream> AcceptTlsAsync(Action? beforeAuthenticate, CancellationToken cancellationToken) =>
        AcceptTlsAsync(beforeAuthenticate, PeerFrames.Protocol, cancellationToken);

    internal ServerClientPool CreatePool(
        TimeSpan? dial = null,
        Func<CancellationToken, ValueTask<EndPoint>>? resolve = null,
        SslClientAuthenticationOptions? tls = null,
        Uri? target = null) => CreateTimedPool(TimeProvider.System, dial, resolve, tls, target);

    internal ServerClientPool CreateTimedPool(
        TimeProvider dialClock,
        TimeSpan? dial = null,
        Func<CancellationToken, ValueTask<EndPoint>>? resolve = null,
        SslClientAuthenticationOptions? tls = null,
        Uri? target = null)
    {
        var address = target ?? new UriBuilder("https", "127.0.0.1", Endpoint.Port).Uri;
        var peer = new ServerPeer { NodeId = Node, Uri = address, InterNodeUri = address };
        var args = new ServerClientPoolArgs
        {
            PolicyFactory = id => ForwardingCallPolicyDefaults.Create(
                new ServerCallPolicyInstrumentation(new ServerCallPolicyMetrics(Meter), new ServerRpcTimeoutMetrics(Meter)),
                id,
                64,
                dialClock),
            TimeProvider = dialClock,
            ForwardConnectTimeout = dial,
            RingFingerprint = Fingerprint,
            Certificate = Material,
            InterNodeMtlsEnabled = true,
            MtlsOptions = new MtlsOptions { InternalListenPort = Endpoint.Port },
            SocketOptions = resolve == null && tls == null
                ? null
                : _ => new PeerSocketOptions(tls ?? NativePeerClient.CreateTlsOptions(address.Host, Node, Material, _verifier), resolve),
        };
        return new ServerClientPool([peer], args, new ServerClientPoolMetrics(Meter), NullLogger<ServerClientPool>.Instance, NullLogger.Instance);
    }

    internal async Task<(PeerOperation Operation, string Fingerprint, int Length)> ExchangePingAsync(IPeerClient client, CancellationToken cancellationToken)
    {
        var call = PingAsync(client, cancellationToken);
        await using var stream = await AcceptTlsAsync(cancellationToken);
        var frame = await ReadAsync(stream, cancellationToken);
        await ReplyAsync(stream, cancellationToken);
        _ = await call;
        return frame;
    }

    private static MtlsCertificate CreateMaterial()
    {
        X509Certificate2? client = null;
        X509Certificate2? authority = null;
        try
        {
            client = SharedClusterCertificates.CreateNodeCertificate("node-a");
            authority = SharedClusterCertificates.CreateTrustAnchor();
            var material = MtlsCertificate.Create(client, authority);
            client = null;
            authority = null;
            return material;
        }
        finally
        {
            client?.Dispose();
            authority?.Dispose();
        }
    }

    private async Task<SslStream> AcceptTlsAsync(Action? beforeAuthenticate, SslApplicationProtocol protocol, CancellationToken cancellationToken)
    {
        var socket = await _listener.AcceptSocketAsync(cancellationToken);
        var stream = new SslStream(new NetworkStream(socket, true));
        try
        {
            var options = new SslServerAuthenticationOptions
            {
                ServerCertificate = _server,
                ClientCertificateRequired = true,
                ApplicationProtocols = [protocol],
                RemoteCertificateValidationCallback = (_, cert, _, _) => cert is X509Certificate2 presented && _verifier.VerifyExpectedPeer(presented, "node-a"),
            };
            beforeAuthenticate?.Invoke();
            await stream.AuthenticateAsServerAsync(options, cancellationToken);
            return stream;
        }
        catch
        {
            await stream.DisposeAsync();
            throw;
        }
    }
}
