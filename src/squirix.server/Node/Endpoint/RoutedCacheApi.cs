using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Runtime.Contracts;

namespace Squirix.Server.Node.Endpoint;

/// <summary>Binds a cache namespace to the routed cache contract.</summary>
/// <typeparam name="T">The cache value type.</typeparam>
[Immutable]
internal sealed class RoutedCacheApi<T> : ICacheApi<T>
{
    private readonly string _cacheName;
    private readonly IRequestCache<T> _namespaced;

    internal RoutedCacheApi(IRequestCache<T> namespaced, string cacheName)
    {
        ArgumentNullException.ThrowIfNull(namespaced);
        ArgumentNullException.ThrowIfNull(cacheName);
        _namespaced = namespaced;
        _cacheName = cacheName;
    }

    public ValueTask<NodeCacheAddOrGetResult<T>> AddOrGetAsync(
        string operationId,
        string key,
        NodeCacheEntry<T> entry,
        CancellationToken cancellationToken,
        ICacheRequestContext? context = null) => _namespaced.AddOrGetAsync(operationId, new CacheKey(_cacheName, key), entry, cancellationToken, context);

    public ValueTask<NodeCacheEntry<T>?> GetEntryAsync(string key, CancellationToken cancellationToken, ICacheRequestContext? context = null) =>
        _namespaced.GetEntryAsync(new CacheKey(_cacheName, key), cancellationToken, context);

    public ValueTask<NodeCacheValueResult<T>> GetValueAsync(string key, CancellationToken cancellationToken, ICacheRequestContext? context = null) =>
        _namespaced.GetValueAsync(new CacheKey(_cacheName, key), cancellationToken, context);

    public ValueTask<NodeCacheValueResult<T>> GetValueUtf8Async(Utf8CacheKey key, CancellationToken cancellationToken, ICacheRequestContext? context = null) =>
        _namespaced.GetValueUtf8Async(_cacheName, key, cancellationToken, context);

    public ValueTask<NodeCacheValueRead<T>> GetValueWithDeadlineAsync(string key, CancellationToken cancellationToken, ICacheRequestContext? context = null) =>
        _namespaced.GetValueWithDeadlineAsync(new CacheKey(_cacheName, key), cancellationToken, context);

    public ValueTask<bool> RemoveAsync(string operationId, string key, CancellationToken cancellationToken, ICacheRequestContext? context = null) =>
        _namespaced.RemoveAsync(operationId, new CacheKey(_cacheName, key), cancellationToken, context);

    public ValueTask<bool> RemoveExpirationAsync(string operationId, string key, CancellationToken cancellationToken, ICacheRequestContext? context = null) =>
        _namespaced.RemoveExpirationAsync(operationId, new CacheKey(_cacheName, key), cancellationToken, context);

    public ValueTask SetEntryAsync(string operationId, string key, NodeCacheEntry<T> entry, CancellationToken cancellationToken, ICacheRequestContext? context = null) =>
        _namespaced.SetEntryAsync(operationId, new CacheKey(_cacheName, key), entry, cancellationToken, context);

    public ValueTask<bool> TouchAsync(string operationId, string key, TimeSpan expiration, CancellationToken cancellationToken, ICacheRequestContext? context = null) =>
        _namespaced.TouchAsync(operationId, new CacheKey(_cacheName, key), expiration, cancellationToken, context);

    public ValueTask<bool> TryAddEntryAsync(string operationId, string key, NodeCacheEntry<T> entry, CancellationToken cancellationToken, ICacheRequestContext? context = null) =>
        _namespaced.TryAddEntryAsync(operationId, new CacheKey(_cacheName, key), entry, cancellationToken, context);

    public ValueTask<bool>
        TryReplaceEntryAsync(string operationId, string key, NodeCacheEntry<T> entry, CancellationToken cancellationToken, ICacheRequestContext? context = null) =>
        _namespaced.TryReplaceEntryAsync(operationId, new CacheKey(_cacheName, key), entry, cancellationToken, context);

    public ValueTask<bool> UpdateAsync(string operationId, string key, T? value, CancellationToken cancellationToken, ICacheRequestContext? context = null) =>
        _namespaced.UpdateAsync(operationId, new CacheKey(_cacheName, key), value, cancellationToken, context);
}
