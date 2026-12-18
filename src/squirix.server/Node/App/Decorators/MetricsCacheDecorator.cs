using System;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Node.Observability;
using Squirix.Server.Runtime.Contracts;

namespace Squirix.Server.Node.App.Decorators;

/// <summary>Records generic logical cache operation metrics for the surface.</summary>
/// <typeparam name="T">The cache value type.</typeparam>
[Immutable]
internal sealed class MetricsCacheDecorator<T> : IRequestCache<T>
{
    private readonly IRequestCache<T> _inner;

    private readonly CacheMetrics _metrics;

    internal MetricsCacheDecorator(IRequestCache<T> inner, CacheMetrics metrics)
    {
        ArgumentNullException.ThrowIfNull(inner);
        _inner = inner;
        _metrics = metrics;
    }

    public ValueTask<NodeCacheEntry<T>?> GetEntryAsync(CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null)
    {
        var cacheName = cacheKey.Namespace;
        var key = cacheKey.Key;
        return ObserveAsync(
        cacheName,
        CacheOperationNames.GetEntry,
        static (inner, args, context, ct) => inner.GetEntryAsync(new CacheKey(args.CacheName, args.Key), ct, context),
        new ReadKeyArgs(cacheName, key),
        CacheOperationClassifier.ClassifyNullableReferenceResult,
        request,
        cancellationToken);
    }

    public ValueTask<NodeCacheValueRead<T>> GetValueWithDeadlineAsync(CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null)
    {
        var cacheName = cacheKey.Namespace;
        var key = cacheKey.Key;
        return ObserveAsync(
        cacheName,
        CacheOperationNames.GetEntry,
        static (inner, args, context, ct) => inner.GetValueWithDeadlineAsync(new CacheKey(args.CacheName, args.Key), ct, context),
        new ReadKeyArgs(cacheName, key),
        static result => result.Found ? CacheOperationResults.Ok : CacheOperationResults.NotFound,
        request,
        cancellationToken);
    }

    public ValueTask<NodeCacheValueResult<T>> GetValueAsync(CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null)
    {
        var cacheName = cacheKey.Namespace;
        var key = cacheKey.Key;
        return ObserveAsync(
        cacheName,
        CacheOperationNames.Get,
        static (inner, args, context, ct) => inner.GetValueAsync(new CacheKey(args.CacheName, args.Key), ct, context),
        new ReadKeyArgs(cacheName, key),
        CacheOperationClassifier.ClassifyCacheValueResult,
        request,
        cancellationToken);
    }

    public ValueTask<NodeCacheValueResult<T>> GetValueUtf8Async(string cacheName, Utf8CacheKey key, CancellationToken cancellationToken, ICacheRequestContext? request = null) => ObserveAsync(
        cacheName,
        CacheOperationNames.Get,
        static (inner, args, context, ct) => inner.GetValueUtf8Async(args.CacheName, args.Key, ct, context),
        (CacheName: cacheName, Key: key),
        CacheOperationClassifier.ClassifyCacheValueResult,
        request,
        cancellationToken);

    public ValueTask<bool> RemoveAsync(string operationId, CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null)
    {
        var cacheName = cacheKey.Namespace;
        var key = cacheKey.Key;
        return ObserveAsync(
        cacheName,
        CacheOperationNames.Remove,
        static (inner, args, context, ct) => inner.RemoveAsync(args.OperationId, new CacheKey(args.CacheName, args.Key), ct, context),
        new MutationKeyArgs(operationId, cacheName, key),
        CacheOperationClassifier.ClassifyFoundBool,
        request,
        cancellationToken);
    }

    public ValueTask<bool> RemoveExpirationAsync(string operationId, CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null)
    {
        var cacheName = cacheKey.Namespace;
        var key = cacheKey.Key;
        return ObserveAsync(
        cacheName,
        CacheOperationNames.RemoveExpiration,
        static (inner, args, context, ct) => inner.RemoveExpirationAsync(args.OperationId, new CacheKey(args.CacheName, args.Key), ct, context),
        new MutationKeyArgs(operationId, cacheName, key),
        CacheOperationClassifier.ClassifyFoundBool,
        request,
        cancellationToken);
    }

    public ValueTask SetEntryAsync(string operationId, CacheKey cacheKey, NodeCacheEntry<T> entry, CancellationToken cancellationToken, ICacheRequestContext? request = null)
    {
        var cacheName = cacheKey.Namespace;
        var key = cacheKey.Key;
        return ObserveAsync(
        cacheName,
        CacheOperationNames.Set,
        static (inner, args, context, ct) => inner.SetEntryAsync(args.OperationId, new CacheKey(args.CacheName, args.Key), args.Entry, ct, context),
        new SetEntryArgs<T>(operationId, cacheName, key, entry),
        request,
        cancellationToken);
    }

    public ValueTask<bool> TouchAsync(string operationId, CacheKey cacheKey, TimeSpan expiration, CancellationToken cancellationToken, ICacheRequestContext? request = null)
    {
        var cacheName = cacheKey.Namespace;
        var key = cacheKey.Key;
        return ObserveAsync(
        cacheName,
        CacheOperationNames.Touch,
        static (inner, args, context, ct) => inner.TouchAsync(args.OperationId, new CacheKey(args.CacheName, args.Key), args.Expiration, ct, context),
        new TouchArgs(operationId, cacheName, key, expiration),
        CacheOperationClassifier.ClassifyFoundBool,
        request,
        cancellationToken);
    }

    public ValueTask<bool> TryAddEntryAsync(string operationId, CacheKey cacheKey, NodeCacheEntry<T> entry, CancellationToken cancellationToken, ICacheRequestContext? request = null)
    {
        var cacheName = cacheKey.Namespace;
        var key = cacheKey.Key;
        return ObserveAsync(
        cacheName,
        CacheOperationNames.TryAdd,
        static (inner, args, context, ct) => inner.TryAddEntryAsync(args.OperationId, new CacheKey(args.CacheName, args.Key), args.Entry, ct, context),
        new SetEntryArgs<T>(operationId, cacheName, key, entry),
        CacheOperationClassifier.ClassifyFoundBool,
        request,
        cancellationToken);
    }

    public ValueTask<bool> TryReplaceEntryAsync(string operationId, CacheKey cacheKey, NodeCacheEntry<T> entry, CancellationToken cancellationToken, ICacheRequestContext? request = null)
    {
        var cacheName = cacheKey.Namespace;
        var key = cacheKey.Key;
        return ObserveAsync(
        cacheName,
        CacheOperationNames.Update,
        static (inner, args, context, ct) => inner.TryReplaceEntryAsync(args.OperationId, new CacheKey(args.CacheName, args.Key), args.Entry, ct, context),
        new SetEntryArgs<T>(operationId, cacheName, key, entry),
        CacheOperationClassifier.ClassifyFoundBool,
        request,
        cancellationToken);
    }

    public ValueTask<NodeCacheAddOrGetResult<T>> AddOrGetAsync(string operationId, CacheKey cacheKey, NodeCacheEntry<T> entry, CancellationToken cancellationToken, ICacheRequestContext? request = null)
    {
        var cacheName = cacheKey.Namespace;
        var key = cacheKey.Key;
        return ObserveAsync(
            cacheName,
            CacheOperationNames.GetOrAdd,
            static (inner, args, context, ct) => inner.AddOrGetAsync(args.OperationId, new CacheKey(args.CacheName, args.Key), args.Entry, ct, context),
            new SetEntryArgs<T>(operationId, cacheName, key, entry),
            CacheOperationClassifier.ClassifyAddOrGetResult,
            request,
            cancellationToken);
    }

    public ValueTask<bool> UpdateAsync(string operationId, CacheKey cacheKey, T? value, CancellationToken cancellationToken, ICacheRequestContext? request = null)
    {
        var cacheName = cacheKey.Namespace;
        var key = cacheKey.Key;
        return ObserveAsync(
        cacheName,
        CacheOperationNames.Update,
        static (inner, args, context, ct) => inner.UpdateAsync(args.OperationId, new CacheKey(args.CacheName, args.Key), args.Value, ct, context),
        new UpdateArgs<T>(operationId, cacheName, key, value),
        CacheOperationClassifier.ClassifyFoundBool,
        request,
        cancellationToken);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private ValueTask ObserveAsync<TState>(
        string cacheName,
        string operation,
        Func<IRequestCache<T>, TState, ICacheRequestContext?, CancellationToken, ValueTask> invoke,
        TState state,
        ICacheRequestContext? request,
        CancellationToken cancellationToken) =>
        _metrics.Enabled
            ? ObserveCoreAsync(cacheName, operation, invoke, state, request, cancellationToken)
            : invoke(_inner, state, request, cancellationToken);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private ValueTask<TResult> ObserveAsync<TState, TResult>(
        string cacheName,
        string operation,
        Func<IRequestCache<T>, TState, ICacheRequestContext?, CancellationToken, ValueTask<TResult>> invoke,
        TState state,
        Func<TResult, string> classifyResult,
        ICacheRequestContext? request,
        CancellationToken cancellationToken) =>
        _metrics.Enabled
            ? ObserveCoreAsync(cacheName, operation, invoke, state, classifyResult, request, cancellationToken)
            : invoke(_inner, state, request, cancellationToken);

    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private async ValueTask ObserveCoreAsync<TState>(
        string cacheName,
        string operation,
        Func<IRequestCache<T>, TState, ICacheRequestContext?, CancellationToken, ValueTask> invoke,
        TState state,
        ICacheRequestContext? request,
        CancellationToken cancellationToken)
    {
        var startTimestamp = Stopwatch.GetTimestamp();
        var result = CacheOperationResults.Ok;
        try
        {
            await invoke(_inner, state, request, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (CacheOperationClassifier.IsClassifiedException(ex))
        {
            result = CacheOperationClassifier.ClassifyException(ex);
            throw;
        }
        finally
        {
            Record(cacheName, operation, result, startTimestamp);
        }
    }

    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    private async ValueTask<TResult> ObserveCoreAsync<TState, TResult>(
        string cacheName,
        string operation,
        Func<IRequestCache<T>, TState, ICacheRequestContext?, CancellationToken, ValueTask<TResult>> invoke,
        TState state,
        Func<TResult, string> classifyResult,
        ICacheRequestContext? request,
        CancellationToken cancellationToken)
    {
        var startTimestamp = Stopwatch.GetTimestamp();
        try
        {
            var value = await invoke(_inner, state, request, cancellationToken).ConfigureAwait(false);
            Record(cacheName, operation, classifyResult(value), startTimestamp);
            return value;
        }
        catch (Exception ex) when (CacheOperationClassifier.IsClassifiedException(ex))
        {
            Record(cacheName, operation, CacheOperationClassifier.ClassifyException(ex), startTimestamp);
            throw;
        }
    }

    private void Record(string cacheName, string operation, string result, long startTimestamp) => _metrics.RecordOperation(
        ServerCacheName.NormalizeUnvalidated(cacheName),
        operation,
        result,
        Stopwatch.GetElapsedTime(startTimestamp).TotalSeconds);
}
