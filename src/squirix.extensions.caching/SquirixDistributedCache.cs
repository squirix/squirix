using System;
using System.Diagnostics.CodeAnalysis;
using System.Net.Security;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Caching.Distributed;
using Microsoft.Extensions.Options;
using Squirix.Internal;

namespace Squirix.Extensions.Caching;

/// <summary>Stores Microsoft distributed cache entries in a remote Squirix namespace.</summary>
/// <remarks>The provider opens connections lazily and stores values on the server.</remarks>
public sealed class SquirixDistributedCache : IDistributedCache, IDisposable, IAsyncDisposable
{
    private readonly SynchronousDistributedCache? _synchronous;
    private readonly DistributedCacheSession<RemoteDistributedCache> _session;

    /// <summary>Initializes a new instance of the <see cref="SquirixDistributedCache"/> class with validated configuration.</summary>
    /// <param name="optionsAccessor">Options for this cache instance.</param>
    /// <exception cref="ArgumentNullException"><paramref name="optionsAccessor"/> is null.</exception>
    /// <exception cref="OptionsValidationException">The cache name or endpoints are invalid.</exception>
    public SquirixDistributedCache(IOptions<SquirixCacheOptions> optionsAccessor)
        : this(optionsAccessor, null)
    {
    }

    /// <summary>Initializes a new instance of the <see cref="SquirixDistributedCache"/> class with a caller-owned transport.</summary>
    /// <param name="optionsAccessor">Options for this cache instance.</param>
    /// <param name="tlsOptions">Optional TLS settings for loopback tests.</param>
    /// <exception cref="ArgumentNullException"><paramref name="optionsAccessor"/> is null.</exception>
    /// <exception cref="OptionsValidationException">The cache name or endpoints are invalid.</exception>
    internal SquirixDistributedCache(IOptions<SquirixCacheOptions> optionsAccessor, SslClientAuthenticationOptions? tlsOptions)
    {
        ArgumentNullException.ThrowIfNull(optionsAccessor);
        (_session, _synchronous) = CreateSessions(optionsAccessor.Value, tlsOptions);
    }

    /// <inheritdoc />
    public void Dispose() => Block(DisposeAsync().AsTask());

    /// <inheritdoc />
    /// <exception cref="TimeoutException">The owned client did not finish shutting down within 30 seconds.</exception>
    public ValueTask DisposeAsync()
    {
        var disposal = _session.DisposeAsync();
        _synchronous?.Dispose();
        return disposal;
    }

    /// <inheritdoc />
    /// <remarks>Each network attempt reads and renews the current entry atomically; retries can observe a newer value or a miss.</remarks>
    public byte[]? Get(string key)
    {
        _session.ThrowIfDisposed();
        RemoteDistributedCache.ValidateKey(key);
        return _synchronous != null
            ? _synchronous.Get(key, _session.LifetimeToken)
            : Block(InvokeSyncAsync(() => GetAsync(key, CancellationToken.None)));
    }

    /// <inheritdoc />
    /// <remarks>Each network attempt reads and renews the current entry atomically; retries can observe a newer value or a miss.</remarks>
    public async Task<byte[]?> GetAsync(string key, CancellationToken token = default)
    {
        _session.ThrowIfDisposed();
        RemoteDistributedCache.ValidateKey(key);
        using var linked = _session.Link(token);
        var operationToken = linked?.Token ?? _session.LifetimeToken;
        var cache = await _session.GetAsync(operationToken).ConfigureAwait(false);
        return await cache.GetAsync(key, operationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    /// <exception cref="CommitOutcomeUnknownException">The operation may have taken effect, but its result could not be confirmed.</exception>
    public void Refresh(string key)
    {
        _session.ThrowIfDisposed();
        RemoteDistributedCache.ValidateKey(key);
        if (_synchronous != null)
            _synchronous.Refresh(key, _session.LifetimeToken);
        else
            Block(InvokeSyncAsync(() => RefreshAsync(key, CancellationToken.None)));
    }

    /// <inheritdoc />
    /// <exception cref="CommitOutcomeUnknownException">The operation may have taken effect, but its result could not be confirmed.</exception>
    public async Task RefreshAsync(string key, CancellationToken token = default)
    {
        _session.ThrowIfDisposed();
        RemoteDistributedCache.ValidateKey(key);
        using var linked = _session.Link(token);
        var operationToken = linked?.Token ?? _session.LifetimeToken;
        var cache = await _session.GetAsync(operationToken).ConfigureAwait(false);
        await cache.RefreshAsync(key, operationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    /// <exception cref="CommitOutcomeUnknownException">The operation may have taken effect, but its result could not be confirmed.</exception>
    public void Remove(string key)
    {
        _session.ThrowIfDisposed();
        RemoteDistributedCache.ValidateKey(key);
        if (_synchronous != null)
            _synchronous.Remove(key, _session.LifetimeToken);
        else
            Block(InvokeSyncAsync(() => RemoveAsync(key, CancellationToken.None)));
    }

    /// <inheritdoc />
    /// <exception cref="CommitOutcomeUnknownException">The operation may have taken effect, but its result could not be confirmed.</exception>
    public async Task RemoveAsync(string key, CancellationToken token = default)
    {
        _session.ThrowIfDisposed();
        RemoteDistributedCache.ValidateKey(key);
        using var linked = _session.Link(token);
        var operationToken = linked?.Token ?? _session.LifetimeToken;
        var cache = await _session.GetAsync(operationToken).ConfigureAwait(false);
        await cache.RemoveAsync(key, operationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    /// <exception cref="CommitOutcomeUnknownException">The operation may have taken effect, but its result could not be confirmed.</exception>
    public void Set(string key, byte[] value, DistributedCacheEntryOptions options)
    {
        _session.ThrowIfDisposed();
        RemoteDistributedCache.ValidateKey(key);
        ArgumentNullException.ThrowIfNull(value);
        ArgumentNullException.ThrowIfNull(options);
        if (_synchronous != null)
        {
            var (cap, ttl, sliding) = Normalize(options);
            _synchronous.Set(key, CopyValue(value), cap, ttl, sliding, _session.LifetimeToken);
        }
        else
        {
            Block(InvokeSyncAsync(() => SetAsync(key, value, options, CancellationToken.None)));
        }
    }

    /// <inheritdoc />
    /// <remarks>The earlier of the two absolute deadlines wins when both absolute options are set.</remarks>
    /// <exception cref="CommitOutcomeUnknownException">The operation may have taken effect, but its result could not be confirmed.</exception>
    public Task SetAsync(string key, byte[] value, DistributedCacheEntryOptions options, CancellationToken token = default)
    {
        _session.ThrowIfDisposed();
        RemoteDistributedCache.ValidateKey(key);
        ArgumentNullException.ThrowIfNull(value);
        ArgumentNullException.ThrowIfNull(options);
        var (cap, ttl, sliding) = Normalize(options);
        if (token.CanBeCanceled || _session.GetOpenedOrNull() is not { } opened)
            return SetCoreAsync(key, value, cap, ttl, sliding, token);
        var lifetime = _session.LifetimeToken;
        return lifetime.IsCancellationRequested
            ? Task.FromCanceled(lifetime)
            : opened.SetAsync(key, CopyValue(value), cap, ttl, sliding, lifetime);
    }

    [SuppressMessage("Usage", "VSTHRD002", Justification = "The synchronous interface blocks on work started without the caller's synchronization context.")]
    [SuppressMessage("Usage", "MA0045", Justification = "IDistributedCache exposes a synchronous API.")]
    private static T Block<T>(Task<T> task) => task.GetAwaiter().GetResult();

    [SuppressMessage("Usage", "VSTHRD002", Justification = "The synchronous interface blocks on context-independent work.")]
    [SuppressMessage("Usage", "MA0045", Justification = "IDistributedCache and IDisposable expose synchronous APIs.")]
    private static void Block(Task task) => task.GetAwaiter().GetResult();

    private static byte[] CopyValue(byte[] value)
    {
        var owned = GC.AllocateUninitializedArray<byte>(value.Length);
        value.AsSpan().CopyTo(owned);
        return owned;
    }

    private static (DistributedCacheSession<RemoteDistributedCache> Async, SynchronousDistributedCache? Sync) CreateSessions(SquirixCacheOptions options, SslClientAuthenticationOptions? tlsOptions)
    {
        try
        {
            var name = RemoteDistributedCache.ValidateCacheName(options.CacheName);
            var endpoints = GetValidatedEndpoints(options);
            var tokenProvider = options.ClientOptions.BearerTokenProvider;
            var cluster = options.ClientOptions.ClusterRoutingEnabled;
            var session = new DistributedCacheSession<RemoteDistributedCache>(
                token => RemoteDistributedCache.ConnectAsync(endpoints, tokenProvider, name, token, tlsOptions, cluster),
                TimeProvider.System);
            var synchronous = !cluster && endpoints.Length == 1 ? RemoteDistributedCache.CreateSynchronous(endpoints[0], tokenProvider, name, tlsOptions) : null;
            return (session, synchronous);
        }
        catch (ArgumentException ex)
        {
            throw new OptionsValidationException(Options.DefaultName, typeof(SquirixCacheOptions), [ex.Message]);
        }
    }

    private static Uri[] GetValidatedEndpoints(SquirixCacheOptions options)
    {
        Uri[] endpoints = [.. options.ClientOptions.Endpoints];
        if (endpoints.Length == 0)
            throw new ArgumentException("Configure at least one Squirix endpoint.", nameof(options));

        foreach (var endpoint in endpoints)
        {
            if (endpoint is not { IsAbsoluteUri: true } || endpoint.Scheme is not ("https" or "tcp") || endpoint.Port < 1)
                throw new ArgumentException("Squirix endpoints must be absolute TCP or HTTPS URIs with a port.", nameof(options));
            if (options.ClientOptions.ClusterRoutingEnabled && !string.Equals(endpoint.Scheme, Uri.UriSchemeHttps, StringComparison.Ordinal))
                throw new ArgumentException("Native cluster discovery requires HTTPS endpoints.", nameof(options));
        }

        return endpoints;
    }

    private static async Task<T> InvokeSyncAsync<T>(Func<Task<T>> operation)
    {
        if (SynchronizationContext.Current != null || TaskScheduler.Current != TaskScheduler.Default)
            await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);

        return await operation().ConfigureAwait(false);
    }

    private static async Task InvokeSyncAsync(Func<Task> operation)
    {
        if (SynchronizationContext.Current != null || TaskScheduler.Current != TaskScheduler.Default)
            await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);

        await operation().ConfigureAwait(false);
    }

    private static (long? AbsoluteUnixMs, long? TtlTicks, long? SlidingTicks) Normalize(DistributedCacheEntryOptions options)
    {
        var cap = options.AbsoluteExpiration;
        var relative = options.AbsoluteExpirationRelativeToNow;
        var sliding = options.SlidingExpiration;
        return (cap is { } absolute && absolute <= TimeProvider.System.GetUtcNow()) || relative <= TimeSpan.Zero || sliding <= TimeSpan.Zero
            ? throw new ArgumentOutOfRangeException(nameof(options), "Expiration durations must be positive and an absolute expiration must be in the future.")
            : (cap?.ToUnixTimeMilliseconds(), relative?.Ticks, sliding?.Ticks);
    }

    private async Task SetCoreAsync(string key, byte[] value, long? cap, long? ttl, long? sliding, CancellationToken token)
    {
        using var linked = _session.Link(token);
        var operationToken = linked?.Token ?? _session.LifetimeToken;
        operationToken.ThrowIfCancellationRequested();
        var ownedValue = CopyValue(value);
        var cache = await _session.GetAsync(operationToken).ConfigureAwait(false);
        await cache.SetAsync(key, ownedValue, cap, ttl, sliding, operationToken).ConfigureAwait(false);
    }
}
