using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.Net.Security;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Attributes;
using Squirix.Internal;
using Squirix.Internal.Threading;

namespace Squirix.Client;

/// <summary>Entry point to connect to Squirix servers and get typed cache instances.</summary>
public sealed class SquirixClient : ISquirixClient
{
    private readonly RemoteClientSession _remoteSession;
    private Task? _disposeTask;
    private int _disposed;

    private SquirixClient(RemoteClientSession remoteSession)
    {
        ArgumentNullException.ThrowIfNull(remoteSession);
        _remoteSession = remoteSession;
    }

    /// <inheritdoc/>
    public Clustering.Cluster Cluster => _remoteSession.Cluster;

    /// <summary>Connects using the endpoints in appsettings.json and discovers cluster routing automatically.</summary>
    /// <param name="cancellationToken">Cancellation token for loading settings and client warm-up.</param>
    /// <returns>A remote <see cref="ISquirixClient" /> session.</returns>
    public static ValueTask<ISquirixClient> ConnectAsync(CancellationToken cancellationToken = default) => ConnectFromSettingsAsync(cancellationToken: cancellationToken);

    /// <summary>Connects to a Squirix server endpoint.</summary>
    /// <param name="endpoint">The Squirix server endpoint URI.</param>
    /// <param name="cancellationToken">Cancellation token for client warm-up.</param>
    /// <returns>A remote <see cref="ISquirixClient" /> session.</returns>
    public static ValueTask<ISquirixClient> ConnectAsync(Uri endpoint, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(endpoint);

        var options = new SquirixClientOptions();
        options.Endpoints.Add(endpoint);

        return ConnectAsync(options, null, cancellationToken);
    }

    /// <summary>Connects to Squirix server bootstrap endpoints using client-only options.</summary>
    /// <remarks>
    /// At least one configured endpoint must be reachable; additional endpoints provide transport failover.
    /// See <see cref="SquirixClientOptions.Endpoints" /> for HA semantics.
    /// </remarks>
    /// <param name="configure">Configures remote client endpoints and transport settings.</param>
    /// <param name="cancellationToken">Cancellation token for client warm-up.</param>
    /// <returns>A remote <see cref="ISquirixClient" /> session.</returns>
    public static ValueTask<ISquirixClient> ConnectAsync(Action<SquirixClientOptions> configure, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(configure);

        var options = new SquirixClientOptions();
        configure(options);

        return ConnectAsync(options, null, cancellationToken);
    }

    /// <summary>Connects using appsettings.json with optional programmatic configuration.</summary>
    /// <remarks>
    /// Use HTTPS endpoints from one trusted cluster for automatic leader discovery.
    /// Discovered members may receive the configured credentials.
    /// </remarks>
    /// <param name="configure">Applies overrides and sets runtime options such as the bearer token provider.</param>
    /// <param name="cancellationToken">Cancellation token for loading settings and client warm-up.</param>
    /// <returns>A remote <see cref="ISquirixClient" /> session.</returns>
    public static async ValueTask<ISquirixClient> ConnectFromSettingsAsync(Action<SquirixClientOptions>? configure = null, CancellationToken cancellationToken = default)
    {
        var options = await AppSettings.LoadAsync(cancellationToken).ConfigureAwait(false);
        configure?.Invoke(options);
        return await ConnectAsync(options, null, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Ends the logical client session. Idempotent. InternalCache facades obtained via <see cref="GetCacheAsync{T}" /> throw
    /// <see cref="ObjectDisposedException" /> on subsequent operations. Remote transport resources owned by this session are released.
    /// </summary>
    /// <returns>A <see cref="ValueTask" /> that completes when disposal finishes, also for a call made while another one is still disposing.</returns>
    public ValueTask DisposeAsync() => new(AsyncLazyInitializer.EnsureStartedAsync(ref _disposeTask, this, static client => client.DisposeCoreAsync()));

    /// <summary>Returns the primary <see cref="ICache{T}" /> facade for a logical cache name.</summary>
    /// <typeparam name="T">The value type stored in the cache.</typeparam>
    /// <param name="cacheName">The logical cache name to access.</param>
    /// <param name="cancellationToken">A cancellation token used during cache resolution.</param>
    /// <returns>A non-owning <see cref="ICache{T}" /> facade for the specified cache name.</returns>
    public ValueTask<ICache<T>> GetCacheAsync<T>(string cacheName, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        ThrowIfDisposed();

        var cache = _remoteSession.GetCache<T>(cacheName);
        return ValueTask.FromResult<ICache<T>>(new InternalCache<T>(this, cache));
    }

    internal static async ValueTask<ISquirixClient> ConnectAsync(SquirixClientOptions options, SslClientAuthenticationOptions? tlsOptions, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(options);

        RegisterSerializerContexts(options);
        var session = await RemoteClientSessionFactory.ConnectAsync(
            options.Endpoints,
            options.BearerTokenProvider,
            options.Serializer,
            tlsOptions,
            cancellationToken).ConfigureAwait(false);
        return new SquirixClient(session);
    }

    internal static void RegisterSerializerContexts(SquirixClientOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        for (var i = 0; i < options.JsonSerializerContexts.Count; i++)
            ClientSerializerMetadata.RegisterContext(options.JsonSerializerContexts[i]);
    }

    private async Task DisposeCoreAsync()
    {
        Volatile.Write(ref _disposed, 1);
        await _remoteSession.DisposeAsync().ConfigureAwait(false);
    }

    private void ThrowIfDisposed() => ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

    [Immutable]
    private sealed class InternalCache<T> : IIdentifiedCache<T>
    {
        private readonly IIdentifiedCache<T> _inner;
        private readonly SquirixClient _owner;

        internal InternalCache(SquirixClient owner, IIdentifiedCache<T> inner)
        {
            ArgumentNullException.ThrowIfNull(owner);
            ArgumentNullException.ThrowIfNull(inner);
            _owner = owner;
            _inner = inner;
        }

        public string Namespace => _inner.Namespace;

        public Task AddAsync(string key, T? value, CacheEntryOptions? options = null, CancellationToken cancellationToken = default)
        {
            _owner.ThrowIfDisposed();
            return _inner.AddAsync(key, value, options, cancellationToken);
        }

        /// <inheritdoc />
        public Task<ImmutableArray<CacheClearGroupResult>> ClearAsync(CancellationToken cancellationToken = default)
        {
            _owner.ThrowIfDisposed();
            return _inner.ClearAsync(cancellationToken);
        }

        public Task<CacheEntryResult<T>> GetEntryAsync(string key, CancellationToken cancellationToken = default)
        {
            _owner.ThrowIfDisposed();
            return _inner.GetEntryAsync(key, cancellationToken);
        }

        public Task<CacheExpirationResult> GetExpirationAsync(string key, CancellationToken cancellationToken = default)
        {
            _owner.ThrowIfDisposed();
            return _inner.GetExpirationAsync(key, cancellationToken);
        }

        /// <inheritdoc />
        public Task<IReadOnlyList<CacheBatchItemResult<CacheValueResult<T>>>> GetManyAsync(IReadOnlyList<string> keys, CancellationToken cancellationToken = default)
        {
            _owner.ThrowIfDisposed();
            return _inner.GetManyAsync(keys, cancellationToken);
        }

        public Task<CacheValueResult<T>> GetOrAddAsync(
            string key,
            Func<string, CancellationToken, Task<T?>> valueFactory,
            CacheEntryOptions? options = null,
            CancellationToken cancellationToken = default)
        {
            _owner.ThrowIfDisposed();
            return _inner.GetOrAddAsync(key, valueFactory, options, cancellationToken);
        }

        public Task<CacheValueResult<T>> GetValueAsync(string key, CancellationToken cancellationToken = default)
        {
            _owner.ThrowIfDisposed();
            return _inner.GetValueAsync(key, cancellationToken);
        }

        public Task<bool> RemoveAsync(string key, CancellationToken cancellationToken = default)
        {
            _owner.ThrowIfDisposed();
            return _inner.RemoveAsync(key, cancellationToken);
        }

        public Task<bool> RemoveExpirationAsync(string key, CancellationToken cancellationToken = default)
        {
            _owner.ThrowIfDisposed();
            return _inner.RemoveExpirationAsync(key, cancellationToken);
        }

        /// <inheritdoc />
        public Task<int> RemoveManyAtomicAsync(IReadOnlyList<string> keys, CancellationToken cancellationToken = default)
        {
            _owner.ThrowIfDisposed();
            return _inner.RemoveManyAtomicAsync(keys, cancellationToken);
        }

        /// <inheritdoc />
        public Task<CacheScanPage> ScanAsync(int pageSize, string? cursor = null, CancellationToken cancellationToken = default)
        {
            _owner.ThrowIfDisposed();
            return _inner.ScanAsync(pageSize, cursor, cancellationToken);
        }

        public Task SetAsync(string key, T? value, CacheEntryOptions? options = null, CancellationToken cancellationToken = default)
        {
            _owner.ThrowIfDisposed();
            return _inner.SetAsync(key, value, options, cancellationToken);
        }

        /// <inheritdoc />
        public Task<IReadOnlyList<CacheBatchItemResult<bool>>> SetManyAsync(
            IReadOnlyList<KeyValuePair<string, T?>> entries,
            CacheEntryOptions? options = null,
            CancellationToken cancellationToken = default)
        {
            _owner.ThrowIfDisposed();
            return _inner.SetManyAsync(entries, options, cancellationToken);
        }

        public Task SetWithIdentityAsync(string key, T? value, CacheEntryOptions? options, string operationId, Action<SetAttempt> observe, CancellationToken cancellationToken)
        {
            _owner.ThrowIfDisposed();
            return _inner.SetWithIdentityAsync(key, value, options, operationId, observe, cancellationToken);
        }

        public Task<bool> TouchAsync(string key, TimeSpan expiration, CancellationToken cancellationToken = default)
        {
            _owner.ThrowIfDisposed();
            return _inner.TouchAsync(key, expiration, cancellationToken);
        }

        public Task<bool> TouchAsync(string key, DateTimeOffset absoluteExpiration, CancellationToken cancellationToken = default)
        {
            _owner.ThrowIfDisposed();
            return _inner.TouchAsync(key, absoluteExpiration, cancellationToken);
        }

        public Task<bool> TryAddAsync(string key, T? value, CacheEntryOptions? options = null, CancellationToken cancellationToken = default)
        {
            _owner.ThrowIfDisposed();
            return _inner.TryAddAsync(key, value, options, cancellationToken);
        }

        /// <inheritdoc />
        public Task<bool> TryUpdateAsync(string key, T? value, string versionToken, CancellationToken cancellationToken = default)
        {
            _owner.ThrowIfDisposed();
            return _inner.TryUpdateAsync(key, value, versionToken, cancellationToken);
        }

        public Task<bool> UpdateAsync(string key, T? value, CancellationToken cancellationToken = default)
        {
            _owner.ThrowIfDisposed();
            return _inner.UpdateAsync(key, value, cancellationToken);
        }
    }
}
