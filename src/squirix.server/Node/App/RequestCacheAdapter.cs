using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin;
using Squirix.Server.Core;
using Squirix.Server.Runtime.Contracts;

namespace Squirix.Server.Node.App;

/// <summary>Adapts the synchronous Acorin node cache to the request-layer cache contract.</summary>
/// <typeparam name="T">The cache value type.</typeparam>
internal sealed class RequestCacheAdapter<T> : IRequestCache<T>
{
    private readonly NodeCache<T> _cache;

    internal RequestCacheAdapter(NodeCache<T> cache)
    {
        ArgumentNullException.ThrowIfNull(cache);
        _cache = cache;
    }

    public ValueTask<NodeCacheEntry<T>?> GetEntryAsync(CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null) =>
        ValueTask.FromResult(_cache.GetEntry(cacheKey, cancellationToken));

    public ValueTask<NodeCacheValueResult<T>> GetValueAsync(CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null) =>
        ValueTask.FromResult(_cache.GetValue(cacheKey, cancellationToken));

    public ValueTask<NodeCacheValueResult<T>> GetValueUtf8Async(string cacheName, Utf8CacheKey key, CancellationToken cancellationToken, ICacheRequestContext? request = null) =>
        ValueTask.FromResult(_cache.GetValueUtf8(cacheName, in key, cancellationToken));

    public ValueTask<NodeCacheValueRead<T>> GetValueWithDeadlineAsync(CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null) =>
        ValueTask.FromResult(_cache.GetValueWithDeadline(cacheKey, cancellationToken));

    public ValueTask<bool> RemoveAsync(string operationId, CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null) =>
        ValueTask.FromResult(_cache.Remove(cacheKey, cancellationToken));

    public ValueTask<bool> RemoveExpirationAsync(string operationId, CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null) =>
        ValueTask.FromResult(_cache.RemoveExpiration(cacheKey, cancellationToken));

    public ValueTask SetEntryAsync(string operationId, CacheKey cacheKey, NodeCacheEntry<T> entry, CancellationToken cancellationToken, ICacheRequestContext? request = null)
    {
        _cache.Set(cacheKey, entry, cancellationToken);
        return ValueTask.CompletedTask;
    }

    public ValueTask SetEntryAsync(string operationId, CacheKey cacheKey, NodeCacheEntry<T> entry, int? encodedLength, CancellationToken cancellationToken, ICacheRequestContext? request = null)
    {
        _cache.Set(cacheKey, entry, cancellationToken, encodedLength);
        return ValueTask.CompletedTask;
    }

    public ValueTask<bool> TouchAsync(string operationId, CacheKey cacheKey, TimeSpan expiration, CancellationToken cancellationToken, ICacheRequestContext? request = null) =>
        ValueTask.FromResult(_cache.Touch(cacheKey, expiration, cancellationToken));

    public ValueTask<bool> TryAddEntryAsync(string operationId, CacheKey cacheKey, NodeCacheEntry<T> entry, CancellationToken cancellationToken, ICacheRequestContext? request = null) =>
        ValueTask.FromResult(_cache.TryAdd(cacheKey, entry, cancellationToken));

    public ValueTask<bool> TryAddEntryAsync(string operationId, CacheKey cacheKey, NodeCacheEntry<T> entry, int? encodedLength, CancellationToken cancellationToken, ICacheRequestContext? request = null) =>
        ValueTask.FromResult(_cache.TryAdd(cacheKey, entry, cancellationToken, encodedLength));

    public ValueTask<bool> TryReplaceEntryAsync(string operationId, CacheKey cacheKey, NodeCacheEntry<T> entry, CancellationToken cancellationToken, ICacheRequestContext? request = null) =>
        ValueTask.FromResult(_cache.TryReplace(cacheKey, entry, cancellationToken));

    public ValueTask<bool> UpdateAsync(string operationId, CacheKey cacheKey, T? value, CancellationToken cancellationToken, ICacheRequestContext? request = null) =>
        ValueTask.FromResult(_cache.Update(cacheKey, value, cancellationToken));
}
