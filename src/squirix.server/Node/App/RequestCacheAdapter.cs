using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Core;
using Squirix.Server.Runtime.Contracts;

namespace Squirix.Server.Node.App;

/// <summary>Adapts the consumer cache port to the request-layer cache contract.</summary>
/// <typeparam name="T">The cache value type.</typeparam>
internal sealed class RequestCacheAdapter<T> : IRequestCache<T>
{
    private readonly ICacheOwner<T> _adapter;

    internal RequestCacheAdapter(ICacheOwner<T> adapter)
    {
        ArgumentNullException.ThrowIfNull(adapter);
        _adapter = adapter;
    }

    public ValueTask<NodeCacheEntry<T>?> GetEntryAsync(CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null) =>
        ValueTask.FromResult(_adapter.GetEntry(cacheKey, cancellationToken));

    public ValueTask<NodeCacheValueResult<T>> GetValueAsync(CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null) =>
        ValueTask.FromResult(_adapter.GetValue(cacheKey, cancellationToken));

    public ValueTask<NodeCacheValueResult<T>> GetValueUtf8Async(string cacheName, Utf8CacheKey key, CancellationToken cancellationToken, ICacheRequestContext? request = null) =>
        ValueTask.FromResult(_adapter.GetValueUtf8(cacheName, in key, cancellationToken));

    public ValueTask<NodeCacheValueRead<T>> GetValueWithDeadlineAsync(CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null) =>
        ValueTask.FromResult(_adapter.GetValueWithDeadline(cacheKey, cancellationToken));

    public ValueTask<bool> RemoveAsync(string operationId, CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null) =>
        ValueTask.FromResult(_adapter.Remove(cacheKey, cancellationToken));

    public ValueTask<bool> RemoveExpirationAsync(string operationId, CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null) =>
        ValueTask.FromResult(_adapter.RemoveExpiration(cacheKey, cancellationToken));

    public ValueTask SetEntryAsync(string operationId, CacheKey cacheKey, NodeCacheEntry<T> entry, CancellationToken cancellationToken, ICacheRequestContext? request = null)
    {
        _adapter.Set(cacheKey, entry, cancellationToken);
        return ValueTask.CompletedTask;
    }

    public ValueTask SetEntryAsync(
        string operationId,
        CacheKey cacheKey,
        NodeCacheEntry<T> entry,
        int? encodedLength,
        CancellationToken cancellationToken,
        ICacheRequestContext? request = null)
    {
        _adapter.Set(cacheKey, entry, cancellationToken, encodedLength);
        return ValueTask.CompletedTask;
    }

    public ValueTask<bool> TouchAsync(string operationId, CacheKey cacheKey, TimeSpan expiration, CancellationToken cancellationToken, ICacheRequestContext? request = null) =>
        ValueTask.FromResult(_adapter.Touch(cacheKey, expiration, cancellationToken));

    public ValueTask<bool> TryAddEntryAsync(
        string operationId,
        CacheKey cacheKey,
        NodeCacheEntry<T> entry,
        CancellationToken cancellationToken,
        ICacheRequestContext? request = null) => ValueTask.FromResult(_adapter.TryAdd(cacheKey, entry, cancellationToken));

    public ValueTask<bool> TryAddEntryAsync(
        string operationId,
        CacheKey cacheKey,
        NodeCacheEntry<T> entry,
        int? encodedLength,
        CancellationToken cancellationToken,
        ICacheRequestContext? request = null) => ValueTask.FromResult(_adapter.TryAdd(cacheKey, entry, cancellationToken, encodedLength));

    public ValueTask<bool> TryReplaceEntryAsync(
        string operationId,
        CacheKey cacheKey,
        NodeCacheEntry<T> entry,
        CancellationToken cancellationToken,
        ICacheRequestContext? request = null) => ValueTask.FromResult(_adapter.TryReplace(cacheKey, entry, cancellationToken));

    public ValueTask<bool> UpdateAsync(string operationId, CacheKey cacheKey, T? value, CancellationToken cancellationToken, ICacheRequestContext? request = null) =>
        ValueTask.FromResult(_adapter.Update(cacheKey, value, cancellationToken));
}
