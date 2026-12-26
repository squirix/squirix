using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.TestKit;

namespace Squirix.Server.UnitTests.Support;

/// <summary>Local cache double that journals every replicated write through the real journal coordinator, as the local write chain does.</summary>
[ThreadSafe]
internal sealed class JournalingCache : IRequestCache<StoredValue>
{
    private readonly IJournalCoordinator _journal;

    internal JournalingCache(IJournalCoordinator journal)
    {
        _journal = journal;
    }

    public ValueTask<NodeCacheEntry<StoredValue>?> GetEntryAsync(CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null) =>
        ValueTask.FromResult<NodeCacheEntry<StoredValue>?>(null);

    public ValueTask<NodeCacheValueResult<StoredValue>> GetValueAsync(CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null) =>
        ValueTask.FromResult(new NodeCacheValueResult<StoredValue>(false, default));

    public ValueTask<bool> RemoveAsync(string operationId, CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null) =>
        ValueTask.FromResult(false);

    public ValueTask<bool> RemoveExpirationAsync(string operationId, CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null) =>
        ValueTask.FromResult(false);

    public ValueTask SetEntryAsync(
        string operationId,
        CacheKey cacheKey,
        NodeCacheEntry<StoredValue> entry,
        CancellationToken cancellationToken,
        ICacheRequestContext? request = null)
    {
        var cacheName = cacheKey.Namespace;
        var key = cacheKey.Key;
        return _journal.AppendPutUnderGateAsync(new CacheKey(cacheName, key), JournalEntryPayloadKit.EncodePut("v"), cancellationToken);
    }

    public ValueTask<bool> TouchAsync(string operationId, CacheKey cacheKey, TimeSpan expiration, CancellationToken cancellationToken, ICacheRequestContext? request = null) =>
        ValueTask.FromResult(false);

    public async ValueTask<bool> TryAddEntryAsync(
        string operationId,
        CacheKey cacheKey,
        NodeCacheEntry<StoredValue> entry,
        CancellationToken cancellationToken,
        ICacheRequestContext? request = null)
    {
        var cacheName = cacheKey.Namespace;
        var key = cacheKey.Key;
        await _journal.AppendPutUnderGateAsync(new CacheKey(cacheName, key), JournalEntryPayloadKit.EncodePut("v"), cancellationToken).ConfigureAwait(false);
        return true;
    }

    public ValueTask<bool> UpdateAsync(string operationId, CacheKey cacheKey, StoredValue value, CancellationToken cancellationToken, ICacheRequestContext? request = null) =>
        ValueTask.FromResult(false);
}
