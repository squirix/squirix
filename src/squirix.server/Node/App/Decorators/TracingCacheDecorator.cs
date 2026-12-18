using System;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Node.Observability;
using Squirix.Server.Runtime.Contracts;

namespace Squirix.Server.Node.App.Decorators;

/// <summary>Records bounded logical cache operation spans for the surface.</summary>
/// <typeparam name="T">The cache value type.</typeparam>
[Immutable]
internal sealed class TracingCacheDecorator<T> : IRequestCache<T>
{
    private readonly IRequestCache<T> _inner;
    private readonly string _nodeId;

    internal TracingCacheDecorator(IRequestCache<T> inner, string nodeId)
    {
        ArgumentNullException.ThrowIfNull(inner);
        _inner = inner;
        _nodeId = string.IsNullOrWhiteSpace(nodeId) ? throw new ArgumentException("Node id is required.", nameof(nodeId)) : nodeId;
    }

    public ValueTask<NodeCacheEntry<T>?> GetEntryAsync(CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null)
    {
        var cacheName = cacheKey.Namespace;
        var key = cacheKey.Key;
        return TraceAsync(
        CacheOperationNames.GetEntry,
        static (inner, args, ct, context) => inner.GetEntryAsync(new CacheKey(args.CacheName, args.Key), ct, context),
        new ReadKeyArgs(cacheName, key),
        CacheOperationClassifier.ClassifyNullableReferenceResult,
        request,
        cancellationToken);
    }

    public ValueTask<NodeCacheValueRead<T>> GetValueWithDeadlineAsync(CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null)
    {
        var cacheName = cacheKey.Namespace;
        var key = cacheKey.Key;
        return TraceAsync(
        CacheOperationNames.GetEntry,
        static (inner, args, ct, context) => inner.GetValueWithDeadlineAsync(new CacheKey(args.CacheName, args.Key), ct, context),
        new ReadKeyArgs(cacheName, key),
        static result => result.Found ? CacheOperationResults.Ok : CacheOperationResults.NotFound,
        request,
        cancellationToken);
    }

    public ValueTask<NodeCacheValueResult<T>> GetValueAsync(CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null)
    {
        var cacheName = cacheKey.Namespace;
        var key = cacheKey.Key;
        return TraceAsync(
        CacheOperationNames.Get,
        static (inner, args, ct, context) => inner.GetValueAsync(new CacheKey(args.CacheName, args.Key), ct, context),
        new ReadKeyArgs(cacheName, key),
        CacheOperationClassifier.ClassifyCacheValueResult,
        request,
        cancellationToken);
    }

    public ValueTask<NodeCacheValueResult<T>> GetValueUtf8Async(string cacheName, Utf8CacheKey key, CancellationToken cancellationToken, ICacheRequestContext? request = null) => TraceAsync(
        CacheOperationNames.Get,
        static (inner, args, ct, context) => inner.GetValueUtf8Async(args.CacheName, args.Key, ct, context),
        (CacheName: cacheName, Key: key),
        CacheOperationClassifier.ClassifyCacheValueResult,
        request,
        cancellationToken);

    public ValueTask<bool> RemoveAsync(string operationId, CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null)
    {
        var cacheName = cacheKey.Namespace;
        var key = cacheKey.Key;
        return TraceAsync(
        CacheOperationNames.Remove,
        static (inner, args, ct, context) => inner.RemoveAsync(args.OperationId, new CacheKey(args.CacheName, args.Key), ct, context),
        new MutationKeyArgs(operationId, cacheName, key),
        CacheOperationClassifier.ClassifyFoundBool,
        request,
        cancellationToken);
    }

    public ValueTask<bool> RemoveExpirationAsync(string operationId, CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null)
    {
        var cacheName = cacheKey.Namespace;
        var key = cacheKey.Key;
        return TraceAsync(
        CacheOperationNames.RemoveExpiration,
        static (inner, args, ct, context) => inner.RemoveExpirationAsync(args.OperationId, new CacheKey(args.CacheName, args.Key), ct, context),
        new MutationKeyArgs(operationId, cacheName, key),
        CacheOperationClassifier.ClassifyFoundBool,
        request,
        cancellationToken);
    }

    public ValueTask SetEntryAsync(string operationId, CacheKey cacheKey, NodeCacheEntry<T> entry, CancellationToken cancellationToken, ICacheRequestContext? request = null)
    {
        var cacheName = cacheKey.Namespace;
        var key = cacheKey.Key;
        return TraceAsync(
        CacheOperationNames.Set,
        static (inner, args, ct, context) => inner.SetEntryAsync(args.OperationId, new CacheKey(args.CacheName, args.Key), args.Entry, ct, context),
        new SetEntryArgs<T>(operationId, cacheName, key, entry),
        request,
        cancellationToken);
    }

    public ValueTask<bool> TouchAsync(string operationId, CacheKey cacheKey, TimeSpan expiration, CancellationToken cancellationToken, ICacheRequestContext? request = null)
    {
        var cacheName = cacheKey.Namespace;
        var key = cacheKey.Key;
        return TraceAsync(
        CacheOperationNames.Touch,
        static (inner, args, ct, context) => inner.TouchAsync(args.OperationId, new CacheKey(args.CacheName, args.Key), args.Expiration, ct, context),
        new TouchArgs(operationId, cacheName, key, expiration),
        CacheOperationClassifier.ClassifyFoundBool,
        request,
        cancellationToken);
    }

    public ValueTask<bool> TryAddEntryAsync(string operationId, CacheKey cacheKey, NodeCacheEntry<T> entry, CancellationToken cancellationToken, ICacheRequestContext? request = null)
    {
        var cacheName = cacheKey.Namespace;
        var key = cacheKey.Key;
        return TraceAsync(
        CacheOperationNames.TryAdd,
        static (inner, args, ct, context) => inner.TryAddEntryAsync(args.OperationId, new CacheKey(args.CacheName, args.Key), args.Entry, ct, context),
        new SetEntryArgs<T>(operationId, cacheName, key, entry),
        CacheOperationClassifier.ClassifyFoundBool,
        request,
        cancellationToken);
    }

    public ValueTask<bool> TryReplaceEntryAsync(string operationId, CacheKey cacheKey, NodeCacheEntry<T> entry, CancellationToken cancellationToken, ICacheRequestContext? request = null)
    {
        var cacheName = cacheKey.Namespace;
        var key = cacheKey.Key;
        return TraceAsync(
        CacheOperationNames.Update,
        static (inner, args, ct, context) => inner.TryReplaceEntryAsync(args.OperationId, new CacheKey(args.CacheName, args.Key), args.Entry, ct, context),
        new SetEntryArgs<T>(operationId, cacheName, key, entry),
        CacheOperationClassifier.ClassifyFoundBool,
        request,
        cancellationToken);
    }

    public ValueTask<NodeCacheAddOrGetResult<T>> AddOrGetAsync(string operationId, CacheKey cacheKey, NodeCacheEntry<T> entry, CancellationToken cancellationToken, ICacheRequestContext? request = null)
    {
        var cacheName = cacheKey.Namespace;
        var key = cacheKey.Key;
        return TraceAsync(
            CacheOperationNames.GetOrAdd,
            static (inner, args, ct, context) => inner.AddOrGetAsync(args.OperationId, new CacheKey(args.CacheName, args.Key), args.Entry, ct, context),
            new SetEntryArgs<T>(operationId, cacheName, key, entry),
            CacheOperationClassifier.ClassifyAddOrGetResult,
            request,
            cancellationToken);
    }

    public ValueTask<bool> UpdateAsync(string operationId, CacheKey cacheKey, T? value, CancellationToken cancellationToken, ICacheRequestContext? request = null)
    {
        var cacheName = cacheKey.Namespace;
        var key = cacheKey.Key;
        return TraceAsync(
        CacheOperationNames.Update,
        static (inner, args, ct, context) => inner.UpdateAsync(args.OperationId, new CacheKey(args.CacheName, args.Key), args.Value, ct, context),
        new UpdateArgs<T>(operationId, cacheName, key, value),
        CacheOperationClassifier.ClassifyFoundBool,
        request,
        cancellationToken);
    }

    private static string GetSpanName(string operation) => operation switch
    {
        CacheOperationNames.Get => SpanNames.Get,
        CacheOperationNames.GetOrAdd => SpanNames.GetOrAdd,
        CacheOperationNames.GetEntry => SpanNames.GetEntry,
        CacheOperationNames.Remove => SpanNames.Remove,
        CacheOperationNames.RemoveExpiration => SpanNames.RemoveExpiration,
        CacheOperationNames.Set => SpanNames.Set,
        CacheOperationNames.Touch => SpanNames.Touch,
        CacheOperationNames.TryAdd => SpanNames.TryAdd,
        CacheOperationNames.Update => SpanNames.Update,
        _ => throw new ArgumentOutOfRangeException(nameof(operation), operation, "Unsupported cache operation."),
    };

    private static void RecordResult(Activity? activity, string result)
    {
        if (activity?.IsAllDataRequested != true)
            return;

        _ = activity.SetTag("cache.result", result);
        if (!string.Equals(result, CacheOperationResults.Ok, StringComparison.OrdinalIgnoreCase))
            _ = activity.SetStatus(ActivityStatusCode.Error);
    }

    private Activity? StartActivity(string operation)
    {
        var activity = ActivitySourceHolder.StartInternal(GetSpanName(operation));
        if (activity?.IsAllDataRequested != true)
            return activity;

        _ = activity.SetTag("cache.operation", operation);
        _ = activity.SetTag("squirix.node_id", _nodeId);
        return activity;
    }

    private ValueTask TraceAsync<TState>(
        string operation,
        Func<IRequestCache<T>, TState, CancellationToken, ICacheRequestContext?, ValueTask> invoke,
        TState state,
        ICacheRequestContext? request,
        CancellationToken cancellationToken) =>
        ActivitySourceHolder.HasListeners
            ? TraceCoreAsync(operation, invoke, state, request, cancellationToken)
            : invoke(_inner, state, cancellationToken, request);

    /// <summary>Runs the operation inside a span that starts and ends in this async method.</summary>
    /// <typeparam name="TState">The operation argument type.</typeparam>
    /// <param name="operation">The cache operation name.</param>
    /// <param name="invoke">Calls the inner cache.</param>
    /// <param name="state">The operation arguments.</param>
    /// <param name="request">The inbound operation context.</param>
    /// <param name="cancellationToken">Cancels the operation.</param>
    /// <returns>A task that completes when the inner operation does.</returns>
    /// <remarks>
    /// Without a listener the decorator calls the inner cache directly and skips a state machine. With one, the span must not start in
    /// the synchronous caller: its activity would stay the caller's current one after the await.
    /// </remarks>
    private async ValueTask TraceCoreAsync<TState>(
        string operation,
        Func<IRequestCache<T>, TState, CancellationToken, ICacheRequestContext?, ValueTask> invoke,
        TState state,
        ICacheRequestContext? request,
        CancellationToken cancellationToken)
    {
        using var activity = StartActivity(operation);
        var result = CacheOperationResults.Ok;
        try
        {
            await invoke(_inner, state, cancellationToken, request).ConfigureAwait(false);
        }
        catch (Exception ex) when (CacheOperationClassifier.IsClassifiedException(ex))
        {
            result = CacheOperationClassifier.ClassifyException(ex);
            throw;
        }
        finally
        {
            RecordResult(activity, result);
        }
    }

    private ValueTask<TResult> TraceAsync<TState, TResult>(
        string operation,
        Func<IRequestCache<T>, TState, CancellationToken, ICacheRequestContext?, ValueTask<TResult>> invoke,
        TState state,
        Func<TResult, string> classifyResult,
        ICacheRequestContext? request,
        CancellationToken cancellationToken) =>
        ActivitySourceHolder.HasListeners
            ? TraceCoreAsync(operation, invoke, state, classifyResult, request, cancellationToken)
            : invoke(_inner, state, cancellationToken, request);

    /// <summary>Runs the operation inside a span that starts and ends in this async method, and classifies its result.</summary>
    /// <typeparam name="TState">The operation argument type.</typeparam>
    /// <typeparam name="TResult">The operation result type.</typeparam>
    /// <param name="operation">The cache operation name.</param>
    /// <param name="invoke">Calls the inner cache.</param>
    /// <param name="state">The operation arguments.</param>
    /// <param name="classifyResult">Maps the result to the span result tag.</param>
    /// <param name="request">The inbound operation context.</param>
    /// <param name="cancellationToken">Cancels the operation.</param>
    /// <returns>A task that yields the inner result.</returns>
    private async ValueTask<TResult> TraceCoreAsync<TState, TResult>(
        string operation,
        Func<IRequestCache<T>, TState, CancellationToken, ICacheRequestContext?, ValueTask<TResult>> invoke,
        TState state,
        Func<TResult, string> classifyResult,
        ICacheRequestContext? request,
        CancellationToken cancellationToken)
    {
        using var activity = StartActivity(operation);
        var result = CacheOperationResults.Ok;
        try
        {
            var value = await invoke(_inner, state, cancellationToken, request).ConfigureAwait(false);
            result = classifyResult(value);
            return value;
        }
        catch (Exception ex) when (CacheOperationClassifier.IsClassifiedException(ex))
        {
            result = CacheOperationClassifier.ClassifyException(ex);
            throw;
        }
        finally
        {
            RecordResult(activity, result);
        }
    }

    private static class SpanNames
    {
        internal const string Get = "squirix.cache.get";
        internal const string GetOrAdd = "squirix.cache.get_or_add";
        internal const string GetEntry = "squirix.cache.get_entry";
        internal const string Remove = "squirix.cache.remove";
        internal const string RemoveExpiration = "squirix.cache.remove_expiration";
        internal const string Set = "squirix.cache.set";
        internal const string Touch = "squirix.cache.touch";
        internal const string TryAdd = "squirix.cache.try_add";
        internal const string Update = "squirix.cache.update";
    }
}
