using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Cryptography.X509Certificates;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Adapters.Authentication;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.ClusterRuntime.Transport;
using Squirix.Server.Composition;
using Squirix.Server.Logging;
using Squirix.Server.Networking;
using Squirix.Server.Networking.Binary;
using Squirix.Server.Networking.Management;
using Squirix.Server.Networking.Peer;
using Squirix.Server.Networking.Resp;
using Squirix.Server.Networking.Scurry;
using Squirix.Server.Node.Observability;
using Squirix.Server.Node.Observability.Metrics;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Utils;

namespace Squirix.Server.Node.Hosting;

/// <summary>Owns the node's public client socket and drains it before the storage services stop.</summary>
internal sealed class NativeClientService : INodeService, IAsyncDisposable
{
    private const string Localhost = "localhost";
    private readonly CancellationTokenSource _abort = new();
    private readonly CancellationTokenSource _graceful = new();
    private readonly (Uri? Uri, bool Events) _management;
    private readonly bool _mutationReplay;
    private readonly Uri? _respUri;

    private readonly IServiceProvider _services;
    private readonly X509Certificate2? _suppliedCertificate;
    private readonly TopologyOptions _topology;
    private X509Certificate2Collection? _additionalCertificates;
    private X509Certificate2? _certificate;
    private long _connectionSequence;
    private int _disposeStarted;
    private MtlsCertificate.Hold? _peerMaterial;
    private long _respConnectionSequence;
    private Task _run = Task.CompletedTask;

    internal NativeClientService(
        IServiceProvider services,
        TopologyOptions topology,
        bool mutationReplay,
        Uri? managementUri,
        X509Certificate2? suppliedCertificate,
        Uri? respUri,
        bool enableClusterEvents)
    {
        _services = services;
        _topology = topology;
        _mutationReplay = mutationReplay;
        _management = (managementUri, enableClusterEvents);
        _suppliedCertificate = suppliedCertificate;
        _respUri = respUri;
    }

    internal Uri? ManagementUri { get; private set; }

    internal Uri? RespUri { get; private set; }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposeStarted, 1) != 0)
            return;
        try
        {
            await _abort.CancelAsync().ConfigureAwait(false);
            await _run.WaitAsync(CancellationToken.None).ConfigureAwait(false);
        }
        finally
        {
            _peerMaterial?.Dispose();
            _certificate?.Dispose();
            if (_additionalCertificates != null)
            {
                foreach (var certificate in _additionalCertificates)
                    certificate.Dispose();
            }

            _graceful.Dispose();
            _abort.Dispose();
        }
    }

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var monitoringKey = MonitoringApiKey.Load(Environment.GetEnvironmentVariable("SQUIRIX_MONITORING_API_KEY_FILE"));
        var publicTls = string.Equals(_topology.Uri.Scheme, Uri.UriSchemeHttps, StringComparison.Ordinal);
        var configuredManagement = _management.Uri ?? ReadManagementUri();
        SslServerAuthenticationOptions? tls = null;
        if (publicTls || string.Equals(configuredManagement?.Scheme, Uri.UriSchemeHttps, StringComparison.Ordinal))
        {
            _certificate = AcquireCertificate();
            ListenerCertificate.Validate(_certificate);
            tls = new SslServerAuthenticationOptions { ServerCertificateContext = SslStreamCertificateContext.Create(_certificate, _additionalCertificates, true) };
        }

        var material = _services.Require<MtlsCertificate>();
        var peerPort = material.Enabled ? _services.Require<MtlsOptions>().InternalListenPort : 0;
        var (managementUri, managementAddresses) = await ResolveManagementBindingAsync(configuredManagement, _certificate, peerPort, cancellationToken).ConfigureAwait(false);
        var pairing = LoadPairing(managementUri, monitoringKey);
        var logger = _services.Require<IServerLoggerFactory>().CreateLogger<NativeClientService>();
        _ = _services.Find<PrometheusMetricsScraper>();
        var management = CreateManagementEndpoint(monitoringKey, pairing, managementUri);
        var listeners = new List<(Socket Socket, TcpListenerHost Listener)>();
        var sessions = new List<Task>();

        try
        {
            ListenerBinding.Add(_topology.Uri, socket => CreateBinaryListener(socket, publicTls ? tls : null), listeners);
            var managementIndex = listeners.Count;
            ListenerBinding.Add(
                managementUri,
                socket => new TcpListenerHost(socket, tls, management.ServeAsync, _services.Require<IServerLoggerFactory>().CreateLogger(TcpListenerHost.LogCategory), 64),
                listeners,
                managementAddresses);
            if (listeners[managementIndex].Socket.LocalEndPoint is IPEndPoint boundManagement)
                ManagementUri = new UriBuilder(managementUri) { Port = boundManagement.Port }.Uri;
            AddPeerListener(material, peerPort, listeners);
            AddRespListener(publicTls ? tls : null, listeners);
            foreach (var (socket, _) in listeners)
                LogListening(logger, socket.LocalEndPoint);
            foreach (var (_, listener) in listeners)
                sessions.Add(RunListenerAsync(listener));
            _run = Task.WhenAll(sessions);
            foreach (var session in sessions)
            {
                if (session.IsCompleted)
                    await session.ConfigureAwait(false);
            }
        }
        catch
        {
            await _abort.CancelAsync().ConfigureAwait(false);
            foreach (var (socket, _) in listeners)
                socket.Dispose();
            await Task.WhenAll(sessions).ConfigureAwait(false);
            throw;
        }
    }

    public async Task StopAsync(CancellationToken cancellationToken)
    {
        await _graceful.CancelAsync().ConfigureAwait(false);
        try
        {
            await _run.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            await _abort.CancelAsync().ConfigureAwait(false);
            await _run.WaitAsync(CancellationToken.None).ConfigureAwait(false);
        }
    }

    internal static Uri ResolveDefaultManagementUri(Uri primary, int peerPort, bool certificateMatchesLocalhost)
    {
        var port = primary.Port <= 65533 ? primary.Port + 2 : primary.Port - 2;
        if (port == peerPort)
            port = primary.Port <= 65532 ? primary.Port + 3 : primary.Port - 3;
        var host = certificateMatchesLocalhost ? Localhost : IPAddress.Loopback.ToString();
        return new UriBuilder(string.Equals(primary.Scheme, "tcp", StringComparison.Ordinal) ? Uri.UriSchemeHttp : Uri.UriSchemeHttps, host, port).Uri;
    }

    private static PairingStore InvalidPairingListener() => throw new InvalidOperationException("Monitoring credentials require an HTTPS management listener.");

    private static PairingStore? LoadPairing(Uri managementUri, MonitoringApiKey? monitoringKey)
    {
        var pairing = PairingStore.FromEnvironment();
        return (monitoringKey != null || pairing != null) && !string.Equals(managementUri.Scheme, Uri.UriSchemeHttps, StringComparison.Ordinal)
            ? InvalidPairingListener()
            : pairing;
    }

    private static void LogListening(IServerLogger logger, EndPoint? endpoint)
    {
        if (logger.IsEnabled(ServerLogLevel.Information))
            Events.LogListeningEvent.Write(logger, ServerLogLevel.Information, null, ValueTuple.Create(endpoint));
    }

    private static void LogManagementCertificateMismatch(IServerLogger logger, Uri managementUri)
    {
        if (logger.IsEnabled(ServerLogLevel.Warning))
            Events.LogManagementCertificateMismatchEvent.Write(logger, ServerLogLevel.Warning, null, ValueTuple.Create(managementUri));
    }

    private static Uri ParseManagementUri(string configured)
    {
        var valid = Uri.TryCreate(configured, UriKind.Absolute, out var uri) && string.Equals(uri.Scheme, Uri.UriSchemeHttps, StringComparison.OrdinalIgnoreCase) &&
                    string.Equals(uri.AbsolutePath, "/", StringComparison.Ordinal) && uri.UserInfo.Length == 0 && uri.Query.Length == 0 && uri.Fragment.Length == 0;
        return valid ? uri! : throw new InvalidOperationException("SQUIRIX_MANAGEMENT_URI requires an HTTPS origin.");
    }

    private static Uri? ReadManagementUri()
    {
        var configured = EnvVariables.ReadString("SQUIRIX_MANAGEMENT_URI");
        return configured == null ? null : ParseManagementUri(configured);
    }

    private static async ValueTask<IPAddress[]?> ResolveManagementAddressesAsync(Uri uri, CancellationToken cancellationToken)
    {
        var host = uri.DnsSafeHost;
        if (string.Equals(host, Localhost, StringComparison.OrdinalIgnoreCase) || IPAddress.TryParse(host, out _))
            return null;

        var addresses = await Dns.GetHostAddressesAsync(host, cancellationToken).ConfigureAwait(false);
        if (addresses.Length == 0)
            throw new InvalidOperationException($"The management host {host} resolved to no addresses.");
        foreach (var address in addresses)
        {
            if (address.Equals(IPAddress.Any) || address.Equals(IPAddress.IPv6Any))
                throw new InvalidOperationException($"The management host {host} resolved to a wildcard address.");
        }

        return addresses;
    }

    private X509Certificate2 AcquireCertificate()
    {
        if (_suppliedCertificate != null)
            return new X509Certificate2(_suppliedCertificate);

        var path = EnvVariables.ReadString("SQUIRIX_TLS_CERTIFICATE_PATH");
        if (string.IsNullOrWhiteSpace(path))
            return ListenerCertificate.LoadDevelopment();

        var certificates = X509CertificateLoader.LoadPkcs12CollectionFromFile(path, EnvVariables.ReadString("SQUIRIX_TLS_CERTIFICATE_PASSWORD"));
        _additionalCertificates = certificates;
        foreach (var certificate in certificates)
        {
            if (!certificate.HasPrivateKey)
                continue;

            certificates.Remove(certificate);
            return certificate;
        }

        throw new InvalidOperationException("The TLS certificate requires a private key.");
    }

    private void AddPeerListener(MtlsCertificate material, int peerPort, List<(Socket Socket, TcpListenerHost Listener)> listeners)
    {
        if (!material.Enabled)
            return;

        _peerMaterial = material.Retain();
        var internalUri = new UriBuilder(_topology.Uri) { Scheme = Uri.UriSchemeHttps, Port = peerPort }.Uri;
        var feature = _services.Require<FeatureState>();
        var peer = new NativePeerEndpoint(_services, peerPort, feature.NetworkReplicationEnabled || feature.FoundationOnly);
        var verifier = new PeerHandshakeVerifier(material.PeerChains!, TimeProvider.System, _services.Require<IServerLoggerFactory>().CreateLogger<PeerHandshakeVerifier>());
        var join = _services.Find<CatalogJoinService>();
        var handshake = new InboundPeerHandshake(verifier, material.NodeCertificate!, MtlsTopology.GetRemotePeerNodeIds(_topology), join != null);
        Func<SslStream, IPEndPoint, CancellationToken, CancellationToken, Task> serve = join == null
            ? peer.ServeAsync
            : (stream, remote, graceful, abort) => stream.NegotiatedApplicationProtocol == CatalogJoinWire.Protocol
                ? join.ServeAsync(stream, graceful, abort)
                : peer.ServeAsync(stream, remote, graceful, abort);
        ListenerBinding.Add(
            internalUri,
            socket => new TcpListenerHost(socket, handshake.CreateServerOptions, serve, _services.Require<IServerLoggerFactory>().CreateLogger(TcpListenerHost.LogCategory), 256),
            listeners);
    }

    private void AddRespListener(SslServerAuthenticationOptions? tls, List<(Socket Socket, TcpListenerHost Listener)> listeners)
    {
        if (_respUri == null)
            return;

        var validator = _services.Find<NativeConnectionAuthenticationValidator>();
        var logger = _services.Require<IServerLoggerFactory>().CreateLogger(TcpListenerHost.LogCategory);
        var index = listeners.Count;
        var clock = _services.Require<TimeProvider>();
        var cache = _services.Require<CacheCommands>();
        var discovery = _services.Find<IClusterTopologyDiscovery>();
        var routes = _services.Find<OwnerRouteMetrics>();
        Func<Stream, IPEndPoint, CancellationToken, CancellationToken, Task> serve = (stream, _, graceful, abort) =>
            new Session(validator, cache, Interlocked.Increment(ref _respConnectionSequence), clock, discovery, routes).RunAsync(stream, graceful, abort);
        ListenerBinding.Add(_respUri, socket => new TcpListenerHost(socket, tls, serve, logger, 64), listeners);
        if (listeners[index].Socket.LocalEndPoint is IPEndPoint bound)
            RespUri = new UriBuilder(_respUri) { Port = bound.Port }.Uri;
    }

    private NativeManagementEndpoint CreateManagementEndpoint(MonitoringApiKey? monitoringKey, PairingStore? pairing, Uri managementUri)
    {
        var reads = ClusterHttpReads.Create(_services, managementUri, _management.Events);
        return new NativeManagementEndpoint(
            _services,
            AuthenticateManagementAsync,
            new CategoryLogger<NativeManagementEndpoint>(_services.Require<IServerLoggerFactory>().CreateLogger(NativeManagementEndpoint.LogCategory)),
            monitoringKey,
            pairing,
            reads == null ? null : reads.ReadAsync,
            ClusterHttpCommands.Create(_services, managementUri))
        {
            StreamEvents = _management.Events ? reads!.StreamAsync : null,
        };
    }

    private ValueTask<bool> AuthenticateManagementAsync(string bearer, CancellationToken cancellationToken)
    {
        var validator = _services.Find<NativeConnectionAuthenticationValidator>();
        return validator?.ValidateBearerAsync(bearer, cancellationToken) ?? ValueTask.FromResult(false);
    }

    private TcpListenerHost CreateBinaryListener(Socket socket, SslServerAuthenticationOptions? tls)
    {
        if (socket.LocalEndPoint is not IPEndPoint local)
            throw new InvalidOperationException("The public endpoint must be bound before accepting clients.");
        var manifest = _services.Find<CatalogHostState>()?.Manifest;
        var clusterId = manifest is { Version: GenesisManifest.RangeVersion } ? manifest.ClusterId : Guid.Empty;
        var endpoint = new NativeBinaryEndpoint(_services, local, _mutationReplay, clusterId, NextConnectionId);
        return new TcpListenerHost(socket, tls, endpoint.ServeAsync, _services.Require<IServerLoggerFactory>().CreateLogger(TcpListenerHost.LogCategory), 1024);
    }

    private string NextConnectionId() => Interlocked.Increment(ref _connectionSequence).ToString("x", CultureInfo.InvariantCulture);

    private async ValueTask<(Uri Uri, IPAddress[]? Addresses)> ResolveManagementBindingAsync(
        Uri? configured,
        X509Certificate2? certificate,
        int peerPort,
        CancellationToken cancellationToken)
    {
        var uri = configured ?? ResolveDefaultManagementUri(_topology.Uri, peerPort, certificate?.MatchesHostname(Localhost) ?? false);
        if (configured == null && certificate?.MatchesHostname(uri.IdnHost) == false)
            LogManagementCertificateMismatch(_services.Require<IServerLoggerFactory>().CreateLogger<NativeClientService>(), uri);
        var addresses = await ResolveManagementAddressesAsync(uri, cancellationToken).ConfigureAwait(false);
        return (uri, addresses);
    }

    private async Task RunListenerAsync(TcpListenerHost listener)
    {
        try
        {
            await listener.RunAsync(_graceful.Token, _abort.Token).ConfigureAwait(false);
        }
        catch
        {
            _services.Require<INodeLifetime>().StopApplication();
            await _abort.CancelAsync().ConfigureAwait(false);
            throw;
        }
    }

    private static class Events
    {
        internal static readonly LogEvent LogListeningEvent = new(3036, nameof(LogListening), "Listening on {Endpoint}");

        internal static readonly LogEvent LogManagementCertificateMismatchEvent = new(
            3037,
            nameof(LogManagementCertificateMismatch),
            "The TLS certificate does not cover the default management origin {ManagementUri}. Set SQUIRIX_MANAGEMENT_URI to a bound address covered by the certificate");
    }

    private static class ListenerBinding
    {
        internal static void Add(Uri uri, Func<Socket, TcpListenerHost> create, List<(Socket Socket, TcpListenerHost Listener)> listeners, IPAddress[]? resolvedAddresses = null)
        {
            if (resolvedAddresses != null)
            {
                foreach (var resolved in resolvedAddresses)
                    AddListener(resolved);
                return;
            }

            var host = uri.DnsSafeHost;
            if (string.Equals(host, Localhost, StringComparison.OrdinalIgnoreCase))
            {
                AddListener(IPAddress.Loopback);
                if (Socket.OSSupportsIPv6)
                    AddListener(IPAddress.IPv6Loopback);
                return;
            }

            if (!IPAddress.TryParse(host, out var address))
                address = Socket.OSSupportsIPv6 ? IPAddress.IPv6Any : IPAddress.Any;
            AddListener(address);
            return;

            void AddListener(IPAddress listenAddress)
            {
                var bound = Bind(listenAddress, uri);
                try
                {
                    listeners.Add((bound, create(bound)));
                    if (uri.Port == 0 && bound.LocalEndPoint is IPEndPoint endpoint)
                        uri = new UriBuilder(uri) { Port = endpoint.Port }.Uri;
                }
                catch
                {
                    bound.Dispose();
                    throw;
                }
            }
        }

        private static Socket Bind(IPAddress address, Uri uri)
        {
            var socket = new Socket(address.AddressFamily, SocketType.Stream, ProtocolType.Tcp);
            try
            {
                if (address.Equals(IPAddress.IPv6Any))
                    socket.DualMode = true;
                socket.Bind(new IPEndPoint(address, uri.Port));
                socket.Listen();
                return socket;
            }
            catch (SocketException exception)
            {
                socket.Dispose();
                throw new IOException(
                    $"Cannot bind the Squirix listener at {uri} ({address}, {exception.SocketErrorCode}, native error {exception.NativeErrorCode.ToString(CultureInfo.InvariantCulture)}).",
                    exception);
            }
            catch
            {
                socket.Dispose();
                throw;
            }
        }
    }

    private static class ListenerCertificate
    {
        internal static X509Certificate2 LoadDevelopment()
        {
            using var store = new X509Store(StoreName.My, StoreLocation.CurrentUser);
            store.Open(OpenFlags.OpenExistingOnly);
            X509Certificate2? selected = null;
            var now = TimeProvider.System.GetUtcNow().UtcDateTime;
            foreach (var candidate in store.Certificates)
            {
                if (candidate.HasPrivateKey && candidate.NotBefore.ToUniversalTime() <= now && now < candidate.NotAfter.ToUniversalTime() &&
                    candidate.Extensions["1.3.6.1.4.1.311.84.1.1"] != null && (selected == null || candidate.NotAfter > selected.NotAfter))
                {
                    selected?.Dispose();
                    selected = candidate;
                }
                else
                {
                    candidate.Dispose();
                }
            }

            return selected ?? ThrowMissingCertificate();
        }

        internal static void Validate(X509Certificate2 certificate)
        {
            if (!certificate.HasPrivateKey)
                throw new InvalidOperationException("The TLS server certificate requires a private key.");
            foreach (var extension in certificate.Extensions)
            {
                if (extension is not X509EnhancedKeyUsageExtension usage)
                    continue;
                foreach (var purpose in usage.EnhancedKeyUsages)
                {
                    if (string.Equals(purpose.Value, MtlsCertificateIdentity.ServerAuthOid, StringComparison.Ordinal) ||
                        string.Equals(purpose.Value, "2.5.29.37.0", StringComparison.Ordinal))
                        return;
                }

                throw new InvalidOperationException("The TLS certificate does not permit server authentication.");
            }
        }

        private static X509Certificate2 ThrowMissingCertificate() =>
            throw new InvalidOperationException("Configure SQUIRIX_TLS_CERTIFICATE_PATH or install a development HTTPS certificate.");
    }
}
