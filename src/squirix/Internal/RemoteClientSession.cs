using System;
using System.Net.Security;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Attributes;
using Squirix.Internal.Cluster.Transport;

namespace Squirix.Internal;

[Immutable]
internal sealed class RemoteClientSession : IAsyncDisposable
{
    private readonly EndpointFailover _bootstrapFailover;
    private readonly NativeClusterClient? _cluster;
    private readonly IClientPool _remoteClients;
    private readonly ISquirixSerializer _serializer;

    internal RemoteClientSession(
        IClientPool remoteClients,
        EndpointFailover bootstrapFailover,
        ISquirixSerializer serializer,
        (Func<CancellationToken, ValueTask<string>>? TokenProvider, SslClientAuthenticationOptions? Tls)? cluster = null)
    {
        ArgumentNullException.ThrowIfNull(remoteClients);
        ArgumentNullException.ThrowIfNull(bootstrapFailover);
        ArgumentNullException.ThrowIfNull(serializer);
        _remoteClients = remoteClients;
        _bootstrapFailover = bootstrapFailover;
        _serializer = serializer;
        Cluster = new Clustering.Cluster(remoteClients, bootstrapFailover);
        _cluster = cluster is { } options ? new NativeClusterClient(remoteClients, bootstrapFailover, options.TokenProvider, options.Tls) : null;
    }

    internal Clustering.Cluster Cluster { get; }

    public async ValueTask DisposeAsync()
    {
        _remoteClients.BeginDrain();
        try
        {
            if (_cluster != null)
                await _cluster.DisposeAsync().ConfigureAwait(false);
        }
        finally
        {
            await _remoteClients.DisposeAsync().ConfigureAwait(false);
        }
    }

    internal IIdentifiedCache<T> GetCache<T>(string cacheName) => new RemoteCache<T>(cacheName, _bootstrapFailover, _remoteClients, _serializer, _cluster);

    internal RemoteDistributedCache OpenDistributedCache(string canonicalName) => new(
        this,
        canonicalName,
        new RemoteCache<byte[]>.RemoteCacheRpc(canonicalName, _bootstrapFailover, _remoteClients, _serializer, _cluster));
}
