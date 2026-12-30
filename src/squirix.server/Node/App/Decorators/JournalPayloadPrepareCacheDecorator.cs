using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Runtime.Contracts;

namespace Squirix.Server.Node.App.Decorators;

/// <summary>Prepares and size-checks journal put payloads for owner-local writes before durable logging.</summary>
/// <typeparam name="T">The cache value type.</typeparam>
[Immutable]
internal sealed class JournalPayloadPrepareCacheDecorator<T> : IRequestCache<T>, IReplicaCacheMutations<T>
{
    private readonly JournalLoggingCacheDecorator<T> _journal;

    internal JournalPayloadPrepareCacheDecorator(JournalLoggingCacheDecorator<T> journal)
    {
        ArgumentNullException.ThrowIfNull(journal);
        _journal = journal;
    }

    public ValueTask<NodeCacheAddOrGetResult<T>> AddOrGetAsync(
        string operationId,
        CacheKey cacheKey,
        NodeCacheEntry<T> entry,
        CancellationToken cancellationToken,
        ICacheRequestContext? request = null) => _journal.AddOrGetAsync(operationId, cacheKey, entry, cancellationToken, request);

    public ValueTask<NodeCacheEntry<T>?> GetEntryAsync(CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null) =>
        _journal.GetEntryAsync(cacheKey, cancellationToken, request);

    public ValueTask<NodeCacheValueResult<T>> GetValueAsync(CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null) =>
        _journal.GetValueAsync(cacheKey, cancellationToken, request);

    public ValueTask<NodeCacheValueRead<T>> GetValueWithDeadlineAsync(CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null) =>
        _journal.GetValueWithDeadlineAsync(cacheKey, cancellationToken, request);

    public ValueTask<bool> RemoveAsync(string operationId, CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null) =>
        _journal.RemoveAsync(operationId, cacheKey, cancellationToken, request);

    public ValueTask<bool> RemoveAsync(
        string operationId,
        CacheKey cacheKey,
        bool replicaApply,
        CancellationToken cancellationToken,
        object? scope = null,
        ReplicaEntryOrigin retiredThrough = default) => _journal.RemoveAsync(operationId, cacheKey, replicaApply, cancellationToken, scope, retiredThrough);

    public ValueTask<bool> RemoveExpirationAsync(string operationId, CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null) =>
        _journal.RemoveExpirationAsync(operationId, cacheKey, cancellationToken, request);

    ValueTask IRequestCache<T>.SetEntryAsync(string operationId, CacheKey cacheKey, NodeCacheEntry<T> entry, CancellationToken cancellationToken, ICacheRequestContext? request) =>
        _journal.SetEntryAsync(operationId, cacheKey, entry, cancellationToken, request);

    /// <inheritdoc />
    /// <remarks>An entry with a relative expiration is measured like any other: resolving it adds a deadline the known length may not cover.</remarks>
    public ValueTask SetEntryAsync(
        string operationId,
        CacheKey cacheKey,
        NodeCacheEntry<T> entry,
        int? encodedLength,
        CancellationToken cancellationToken,
        ICacheRequestContext? request = null) => _journal.SetCoreAsync(operationId, cacheKey, entry, encodedLength, (false, request?.LogScope), cancellationToken, request);

    public ValueTask SetEntryAsync(
        string operationId,
        CacheKey cacheKey,
        NodeCacheEntry<T> entry,
        int? encodedLength,
        (bool ReplicaApply, object? Scope) mutation,
        CancellationToken cancellationToken) => _journal.SetEntryAsync(operationId, cacheKey, entry, encodedLength, mutation, cancellationToken);

    public ValueTask<bool> TouchAsync(string operationId, CacheKey cacheKey, TimeSpan expiration, CancellationToken cancellationToken, ICacheRequestContext? request = null) =>
        _journal.TouchAsync(operationId, cacheKey, expiration, cancellationToken, request);

    public ValueTask<bool> TryAddEntryAsync(
        string operationId,
        CacheKey cacheKey,
        NodeCacheEntry<T> entry,
        CancellationToken cancellationToken,
        ICacheRequestContext? request = null) => _journal.TryAddEntryAsync(operationId, cacheKey, entry, cancellationToken, request);

    public ValueTask<bool> TryReplaceEntryAsync(
        string operationId,
        CacheKey cacheKey,
        NodeCacheEntry<T> entry,
        CancellationToken cancellationToken,
        ICacheRequestContext? request = null) => _journal.TryReplaceEntryAsync(operationId, cacheKey, entry, cancellationToken, request);

    public ValueTask<bool> UpdateAsync(string operationId, CacheKey cacheKey, T? value, CancellationToken cancellationToken, ICacheRequestContext? request = null) =>
        _journal.UpdateAsync(operationId, cacheKey, value, cancellationToken, request);
}
