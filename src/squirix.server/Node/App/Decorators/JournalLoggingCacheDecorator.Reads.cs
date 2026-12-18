using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Core;
using Squirix.Server.Runtime.Contracts;

namespace Squirix.Server.Node.App.Decorators;

internal sealed partial class JournalLoggingCacheDecorator<T>
{
    public ValueTask<NodeCacheEntry<T>?> GetEntryAsync(CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null)
    {
        return string.Equals(cacheKey.Namespace, _orderedReadCacheName, StringComparison.Ordinal)
            ? _executor.ReadUnderMutationLockAsync(
                cacheKey,
                _inner,
                static (inner, address, token) => inner.GetEntryAsync(address, token),
                cancellationToken)
            : _inner.GetEntryAsync(cacheKey, cancellationToken);
    }

    public ValueTask<NodeCacheValueResult<T>> GetValueAsync(CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null)
    {
        return string.Equals(cacheKey.Namespace, _orderedReadCacheName, StringComparison.Ordinal)
            ? _executor.ReadUnderMutationLockAsync(
                cacheKey,
                _inner,
                static (inner, address, token) => inner.GetValueAsync(address, token),
                cancellationToken)
            : _inner.GetValueAsync(cacheKey, cancellationToken);
    }

    public ValueTask<NodeCacheValueRead<T>> GetValueWithDeadlineAsync(CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null)
    {
        return string.Equals(cacheKey.Namespace, _orderedReadCacheName, StringComparison.Ordinal)
            ? _executor.ReadUnderMutationLockAsync(
                cacheKey,
                _inner,
                static (inner, address, token) => inner.GetValueWithDeadlineAsync(address, token),
                cancellationToken)
            : _inner.GetValueWithDeadlineAsync(cacheKey, cancellationToken);
    }

    public async ValueTask<NodeCacheAddOrGetResult<T>> AddOrGetAsync(string operationId, CacheKey cacheKey, NodeCacheEntry<T> entry, CancellationToken cancellationToken, ICacheRequestContext? request = null)
    {
        return await TryAddEntryAsync(operationId, cacheKey, entry, cancellationToken, request).ConfigureAwait(false)
            ? new NodeCacheAddOrGetResult<T>(true, default)
            : new NodeCacheAddOrGetResult<T>(false, await GetValueAsync(cacheKey, cancellationToken, request).ConfigureAwait(false));
    }
}
