using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Runtime.Contracts;

namespace Squirix.Server.Acorin;

/// <summary>Adapts the process-local physical cache to the logical namespaced contract.</summary>
/// <typeparam name="T">The cache value type.</typeparam>
[Immutable]
internal sealed class ClientCache<T> : ILogicalNamespacedCache<T>
{
    private readonly NodeCache<T> _cache;

    internal ClientCache(NodeCache<T> cache)
    {
        ArgumentNullException.ThrowIfNull(cache);
        _cache = cache;
    }

    public ValueTask<NodeCacheEntry<T>?> GetEntryAsync(string cacheName, string key, CancellationToken cancellationToken) =>
        ValueTask.FromResult(_cache.GetEntry(Key(cacheName, key), cancellationToken));

    public ValueTask<NodeCacheValueResult<T>> GetValueAsync(string cacheName, string key, CancellationToken cancellationToken) =>
        ValueTask.FromResult(_cache.GetValue(Key(cacheName, key), cancellationToken));

    public ValueTask<NodeCacheValueResult<T>> GetValueUtf8Async(string cacheName, Utf8CacheKey key, CancellationToken cancellationToken) =>
        ValueTask.FromResult(_cache.GetValueUtf8(cacheName, in key, cancellationToken));

    public ValueTask<NodeCacheValueRead<T>> GetValueWithDeadlineAsync(string cacheName, string key, CancellationToken cancellationToken) =>
        ValueTask.FromResult(_cache.GetValueWithDeadline(Key(cacheName, key), cancellationToken));

    public ValueTask<bool> RemoveAsync(string operationId, string cacheName, string key, CancellationToken cancellationToken) =>
        ValueTask.FromResult(_cache.Remove(Key(cacheName, key), cancellationToken));

    public ValueTask<bool> RemoveExpirationAsync(string operationId, string cacheName, string key, CancellationToken cancellationToken) =>
        ValueTask.FromResult(_cache.RemoveExpiration(Key(cacheName, key), cancellationToken));

    public ValueTask SetEntryAsync(string operationId, string cacheName, string key, NodeCacheEntry<T> entry, CancellationToken cancellationToken)
    {
        _cache.Set(Key(cacheName, key), entry, cancellationToken);
        return ValueTask.CompletedTask;
    }

    public ValueTask SetEntryAsync(string operationId, string cacheName, string key, NodeCacheEntry<T> entry, int? encodedLength, CancellationToken cancellationToken)
    {
        _cache.Set(Key(cacheName, key), entry, cancellationToken, encodedLength);
        return ValueTask.CompletedTask;
    }

    public ValueTask<bool> TouchAsync(string operationId, string cacheName, string key, TimeSpan expiration, CancellationToken cancellationToken) =>
        ValueTask.FromResult(_cache.Touch(Key(cacheName, key), expiration, cancellationToken));

    public ValueTask<bool> TryAddEntryAsync(string operationId, string cacheName, string key, NodeCacheEntry<T> entry, CancellationToken cancellationToken) =>
        ValueTask.FromResult(_cache.TryAdd(Key(cacheName, key), entry, cancellationToken));

    public ValueTask<bool> TryAddEntryAsync(string operationId, string cacheName, string key, NodeCacheEntry<T> entry, int? encodedLength, CancellationToken cancellationToken) =>
        ValueTask.FromResult(_cache.TryAdd(Key(cacheName, key), entry, cancellationToken, encodedLength));

    public ValueTask<bool> TryReplaceEntryAsync(string operationId, string cacheName, string key, NodeCacheEntry<T> entry, CancellationToken cancellationToken) =>
        ValueTask.FromResult(_cache.TryReplace(Key(cacheName, key), entry, cancellationToken));

    public ValueTask<bool> UpdateAsync(string operationId, string cacheName, string key, T? value, CancellationToken cancellationToken) =>
        ValueTask.FromResult(_cache.Update(Key(cacheName, key), value, cancellationToken));

    private static CacheKey Key(string cacheName, string key) => new(cacheName, key);
}
