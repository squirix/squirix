using System;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Core;

namespace Squirix.Server.Runtime.Contracts;

/// <summary>Request-layer cache surface. Keys are normalized to <see cref="CacheKey" /> before entering the pipeline.</summary>
/// <typeparam name="T">The cache value type.</typeparam>
internal interface IRequestCache<T>
{
    ValueTask<NodeCacheEntry<T>?> GetEntryAsync(CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null);

    ValueTask<NodeCacheValueResult<T>> GetValueAsync(CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null);

    ValueTask<NodeCacheValueResult<T>> GetValueUtf8Async(string cacheName, Utf8CacheKey key, CancellationToken cancellationToken, ICacheRequestContext? request = null) =>
        GetValueAsync(new CacheKey(cacheName, Encoding.UTF8.GetString(key.Bytes.Span)), cancellationToken, request);

    async ValueTask<NodeCacheValueRead<T>> GetValueWithDeadlineAsync(CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null)
    {
        var entry = await GetEntryAsync(cacheKey, cancellationToken, request).ConfigureAwait(false);
        return entry == null ? default : new NodeCacheValueRead<T>(true, entry.Value, entry.ExpiresUtc);
    }

    ValueTask<bool> RemoveAsync(string operationId, CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null);

    ValueTask<bool> RemoveExpirationAsync(string operationId, CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null);

    ValueTask SetEntryAsync(string operationId, CacheKey cacheKey, NodeCacheEntry<T> entry, CancellationToken cancellationToken, ICacheRequestContext? request = null);

    ValueTask SetEntryAsync(
        string operationId,
        CacheKey cacheKey,
        NodeCacheEntry<T> entry,
        int? encodedLength,
        CancellationToken cancellationToken,
        ICacheRequestContext? request = null) => SetEntryAsync(operationId, cacheKey, entry, cancellationToken, request);

    ValueTask<bool> TouchAsync(string operationId, CacheKey cacheKey, TimeSpan expiration, CancellationToken cancellationToken, ICacheRequestContext? request = null);

    ValueTask<bool> TryAddEntryAsync(string operationId, CacheKey cacheKey, NodeCacheEntry<T> entry, CancellationToken cancellationToken, ICacheRequestContext? request = null);

    async ValueTask<NodeCacheAddOrGetResult<T>> AddOrGetAsync(
        string operationId,
        CacheKey cacheKey,
        NodeCacheEntry<T> entry,
        CancellationToken cancellationToken,
        ICacheRequestContext? request = null)
    {
        return await TryAddEntryAsync(operationId, cacheKey, entry, cancellationToken, request).ConfigureAwait(false)
            ? new NodeCacheAddOrGetResult<T>(true, default)
            : new NodeCacheAddOrGetResult<T>(false, await GetValueAsync(cacheKey, cancellationToken, request).ConfigureAwait(false));
    }

    ValueTask<bool> TryAddEntryAsync(
        string operationId,
        CacheKey cacheKey,
        NodeCacheEntry<T> entry,
        int? encodedLength,
        CancellationToken cancellationToken,
        ICacheRequestContext? request = null) => TryAddEntryAsync(operationId, cacheKey, entry, cancellationToken, request);

    ValueTask<bool> TryReplaceEntryAsync(
        string operationId,
        CacheKey cacheKey,
        NodeCacheEntry<T> entry,
        CancellationToken cancellationToken,
        ICacheRequestContext? request = null) => ValueTask.FromException<bool>(new NotSupportedException("Conditional replacement is unavailable for this cache."));

    ValueTask<bool> UpdateAsync(string operationId, CacheKey cacheKey, T? value, CancellationToken cancellationToken, ICacheRequestContext? request = null);
}
