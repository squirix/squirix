using System;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Errors;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Utils;

namespace Squirix.Server.Node.App.Decorators;

/// <summary>Applies public/runtime cache operation validation before admission, metrics, journal, and mutation.</summary>
/// <typeparam name="T">The cache value type.</typeparam>
[Immutable]
internal sealed class ValidationCacheDecorator<T> : IRequestCache<T>
{
    private readonly IRequestCache<T> _inner;
    private readonly IRoutedKeyContext? _keyValidation;
    private readonly int _valueLimit;

    internal ValidationCacheDecorator(IRequestCache<T> inner, int valueLimit = int.MaxValue, IRoutedKeyContext? keyValidation = null)
    {
        ArgumentNullException.ThrowIfNull(inner);
        _inner = inner;
        _valueLimit = valueLimit;
        _keyValidation = keyValidation;
    }

    public ValueTask<NodeCacheAddOrGetResult<T>> AddOrGetAsync(
        string operationId,
        CacheKey cacheKey,
        NodeCacheEntry<T> entry,
        CancellationToken cancellationToken,
        ICacheRequestContext? request = null)
    {
        var key = cacheKey.Key;

        _ = CacheKeyValidator.Validate(key, nameof(key), request ?? _keyValidation);
        ArgumentNullException.ThrowIfNull(entry);
        EntryTagsGuard.EnsureWithinLimits(entry.Tags);
        ValidateLocalValue(entry.Value, request?.Forwarded == true, entry.PendingWrite);
        cancellationToken.ThrowIfCancellationRequested();
        return _inner.AddOrGetAsync(operationId, cacheKey, entry, cancellationToken, request);
    }

    public ValueTask<NodeCacheEntry<T>?> GetEntryAsync(CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null)
    {
        var key = cacheKey.Key;

        _ = CacheKeyValidator.Validate(key, nameof(key), request ?? _keyValidation);
        cancellationToken.ThrowIfCancellationRequested();
        return _inner.GetEntryAsync(cacheKey, cancellationToken, request);
    }

    public ValueTask<NodeCacheValueResult<T>> GetValueAsync(CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null)
    {
        var key = cacheKey.Key;

        _ = CacheKeyValidator.Validate(key, nameof(key), request ?? _keyValidation);
        cancellationToken.ThrowIfCancellationRequested();
        return _inner.GetValueAsync(cacheKey, cancellationToken, request);
    }

    public ValueTask<NodeCacheValueResult<T>> GetValueUtf8Async(string cacheName, Utf8CacheKey key, CancellationToken cancellationToken, ICacheRequestContext? request = null)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return _inner.GetValueUtf8Async(cacheName, key, cancellationToken, request);
    }

    public ValueTask<NodeCacheValueRead<T>> GetValueWithDeadlineAsync(CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null)
    {
        var key = cacheKey.Key;

        _ = CacheKeyValidator.Validate(key, nameof(key), request ?? _keyValidation);
        cancellationToken.ThrowIfCancellationRequested();
        return _inner.GetValueWithDeadlineAsync(cacheKey, cancellationToken, request);
    }

    public ValueTask<bool> RemoveAsync(string operationId, CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null)
    {
        var key = cacheKey.Key;

        _ = CacheKeyValidator.Validate(key, nameof(key), request ?? _keyValidation);
        cancellationToken.ThrowIfCancellationRequested();
        return _inner.RemoveAsync(operationId, cacheKey, cancellationToken, request);
    }

    public ValueTask<bool> RemoveExpirationAsync(string operationId, CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null)
    {
        var key = cacheKey.Key;

        _ = CacheKeyValidator.Validate(key, nameof(key), request ?? _keyValidation);
        cancellationToken.ThrowIfCancellationRequested();
        return _inner.RemoveExpirationAsync(operationId, cacheKey, cancellationToken, request);
    }

    public ValueTask SetEntryAsync(string operationId, CacheKey cacheKey, NodeCacheEntry<T> entry, CancellationToken cancellationToken, ICacheRequestContext? request = null)
    {
        var key = cacheKey.Key;

        _ = CacheKeyValidator.Validate(key, nameof(key), request ?? _keyValidation);
        ArgumentNullException.ThrowIfNull(entry);
        EntryTagsGuard.EnsureWithinLimits(entry.Tags);
        ValidateLocalValue(entry.Value, request?.Forwarded == true, entry.PendingWrite);
        cancellationToken.ThrowIfCancellationRequested();
        return _inner.SetEntryAsync(operationId, cacheKey, entry, cancellationToken, request);
    }

    public ValueTask<bool> TouchAsync(string operationId, CacheKey cacheKey, TimeSpan expiration, CancellationToken cancellationToken, ICacheRequestContext? request = null)
    {
        var key = cacheKey.Key;

        _ = CacheKeyValidator.Validate(key, nameof(key), request ?? _keyValidation);
        expiration.ThrowIfNegativeOrZero(nameof(expiration), "expiration must be greater than zero.");
        cancellationToken.ThrowIfCancellationRequested();
        return _inner.TouchAsync(operationId, cacheKey, expiration, cancellationToken, request);
    }

    public ValueTask<bool> TryAddEntryAsync(
        string operationId,
        CacheKey cacheKey,
        NodeCacheEntry<T> entry,
        CancellationToken cancellationToken,
        ICacheRequestContext? request = null)
    {
        var key = cacheKey.Key;

        _ = CacheKeyValidator.Validate(key, nameof(key), request ?? _keyValidation);
        ArgumentNullException.ThrowIfNull(entry);
        EntryTagsGuard.EnsureWithinLimits(entry.Tags);
        ValidateLocalValue(entry.Value, request?.Forwarded == true, entry.PendingWrite);
        cancellationToken.ThrowIfCancellationRequested();
        return _inner.TryAddEntryAsync(operationId, cacheKey, entry, cancellationToken, request);
    }

    public ValueTask<bool> TryReplaceEntryAsync(
        string operationId,
        CacheKey cacheKey,
        NodeCacheEntry<T> entry,
        CancellationToken cancellationToken,
        ICacheRequestContext? request = null)
    {
        var key = cacheKey.Key;

        _ = CacheKeyValidator.Validate(key, nameof(key), request ?? _keyValidation);
        ArgumentNullException.ThrowIfNull(entry);
        EntryTagsGuard.EnsureWithinLimits(entry.Tags);
        ValidateLocalValue(entry.Value, request?.Forwarded == true, entry.PendingWrite);
        cancellationToken.ThrowIfCancellationRequested();
        return _inner.TryReplaceEntryAsync(operationId, cacheKey, entry, cancellationToken, request);
    }

    public ValueTask<bool> UpdateAsync(string operationId, CacheKey cacheKey, T? value, CancellationToken cancellationToken, ICacheRequestContext? request = null)
    {
        var key = cacheKey.Key;

        _ = CacheKeyValidator.Validate(key, nameof(key), request ?? _keyValidation);
        cancellationToken.ThrowIfCancellationRequested();
        ValidateLocalValue(value, request?.Forwarded == true);
        return _inner.UpdateAsync(operationId, cacheKey, value, cancellationToken, request);
    }

    private int MeasureValue(T? value) => NodeCacheEntry<T>.NormalizeValue(value) switch
    {
        byte[] bytes => bytes.Length,
        JsonUtf8Value json => json.Length,
        string text when text.Length > _valueLimit / 3 => Encoding.UTF8.GetByteCount(text),
        _ => 0,
    };

    private void ValidateLocalValue(T? value, bool forwarded, DistributedCacheWrite? pending = null)
    {
        if (_valueLimit == int.MaxValue || forwarded)
            return;

        var length = pending?.PayloadLength ?? (value is StoredValue stored ? stored.Bytes.Length : MeasureValue(value));
        if (length > _valueLimit)
            throw ServerOpContract.PayloadTooLarge(_valueLimit);
    }
}
