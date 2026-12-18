using System;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Errors;
using Squirix.Server.Node.Backpressure;
using Squirix.Server.Runtime.Contracts;

namespace Squirix.Server.Node.App.Decorators;

/// <summary>Applies runtime cache-operation backpressure before logical cache operations enter the inner runtime pipeline.</summary>
/// <typeparam name="T">The cache value type.</typeparam>
[Immutable]
internal sealed class BackpressureCacheDecorator<T> : IRequestCache<T>
{
    private readonly IBackpressureClientIdResolver _clientIdResolver;
    private readonly IBackpressureGate _gate;
    private readonly IRequestCache<T> _inner;

    internal BackpressureCacheDecorator(IRequestCache<T> inner, IBackpressureGate gate, IBackpressureClientIdResolver clientIdResolver)
    {
        ArgumentNullException.ThrowIfNull(inner);
        ArgumentNullException.ThrowIfNull(gate);
        ArgumentNullException.ThrowIfNull(clientIdResolver);
        _inner = inner;
        _gate = gate;
        _clientIdResolver = clientIdResolver;
    }

    public ValueTask<NodeCacheAddOrGetResult<T>> AddOrGetAsync(
        string operationId,
        CacheKey cacheKey,
        NodeCacheEntry<T> entry,
        CancellationToken cancellationToken,
        ICacheRequestContext? request = null)
    {
        return WithBackpressureAsync(
            CacheOperationNames.GetOrAdd,
            static (inner, args, context, ct) => inner.AddOrGetAsync(args.OperationId, args.Key, args.Entry, ct, context),
            new SetEntryArgs<T>(operationId, cacheKey, entry),
            request,
            cancellationToken);
    }

    public ValueTask<NodeCacheEntry<T>?> GetEntryAsync(CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null)
    {
        return WithBackpressureAsync(
            CacheOperationNames.GetEntry,
            static (inner, args, context, ct) => inner.GetEntryAsync(args, ct, context),
            cacheKey,
            request,
            cancellationToken);
    }

    public ValueTask<NodeCacheValueResult<T>> GetValueAsync(CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null) => WithBackpressureAsync(
        CacheOperationNames.Get,
        static (inner, args, context, ct) => inner.GetValueAsync(args, ct, context),
        cacheKey,
        request,
        cancellationToken);

    public ValueTask<NodeCacheValueResult<T>> GetValueUtf8Async(string cacheName, Utf8CacheKey key, CancellationToken cancellationToken, ICacheRequestContext? request = null) =>
        WithBackpressureAsync(
            CacheOperationNames.Get,
            static (inner, args, context, ct) => inner.GetValueUtf8Async(args.CacheName, args.Key, ct, context),
            (CacheName: cacheName, Key: key),
            request,
            cancellationToken);

    public ValueTask<NodeCacheValueRead<T>> GetValueWithDeadlineAsync(CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null)
    {
        return WithBackpressureAsync(
            CacheOperationNames.GetEntry,
            static (inner, args, context, ct) => inner.GetValueWithDeadlineAsync(args, ct, context),
            cacheKey,
            request,
            cancellationToken);
    }

    public ValueTask<bool> RemoveAsync(string operationId, CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null)
    {
        return WithBackpressureAsync(
            CacheOperationNames.Remove,
            static (inner, args, context, ct) => inner.RemoveAsync(args.OperationId, args.Key, ct, context),
            new MutationKeyArgs(operationId, cacheKey),
            request,
            cancellationToken);
    }

    public ValueTask<bool> RemoveExpirationAsync(string operationId, CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null)
    {
        return WithBackpressureAsync(
            CacheOperationNames.RemoveExpiration,
            static (inner, args, context, ct) => inner.RemoveExpirationAsync(args.OperationId, args.Key, ct, context),
            new MutationKeyArgs(operationId, cacheKey),
            request,
            cancellationToken);
    }

    public ValueTask SetEntryAsync(string operationId, CacheKey cacheKey, NodeCacheEntry<T> entry, CancellationToken cancellationToken, ICacheRequestContext? request = null)
    {
        return WithBackpressureAsync(
            CacheOperationNames.Set,
            static (inner, args, context, ct) => inner.SetEntryAsync(args.OperationId, args.Key, args.Entry, ct, context),
            new SetEntryArgs<T>(operationId, cacheKey, entry),
            request,
            cancellationToken);
    }

    public ValueTask<bool> TouchAsync(string operationId, CacheKey cacheKey, TimeSpan expiration, CancellationToken cancellationToken, ICacheRequestContext? request = null)
    {
        return WithBackpressureAsync(
            CacheOperationNames.Touch,
            static (inner, args, context, ct) => inner.TouchAsync(args.OperationId, args.Key, args.Expiration, ct, context),
            new TouchArgs(operationId, cacheKey, expiration),
            request,
            cancellationToken);
    }

    public ValueTask<bool> TryAddEntryAsync(
        string operationId,
        CacheKey cacheKey,
        NodeCacheEntry<T> entry,
        CancellationToken cancellationToken,
        ICacheRequestContext? request = null)
    {
        return WithBackpressureAsync(
            CacheOperationNames.TryAdd,
            static (inner, args, context, ct) => inner.TryAddEntryAsync(args.OperationId, args.Key, args.Entry, ct, context),
            new SetEntryArgs<T>(operationId, cacheKey, entry),
            request,
            cancellationToken);
    }

    public ValueTask<bool> TryReplaceEntryAsync(
        string operationId,
        CacheKey cacheKey,
        NodeCacheEntry<T> entry,
        CancellationToken cancellationToken,
        ICacheRequestContext? request = null)
    {
        return WithBackpressureAsync(
            CacheOperationNames.Update,
            static (inner, args, context, ct) => inner.TryReplaceEntryAsync(args.OperationId, args.Key, args.Entry, ct, context),
            new SetEntryArgs<T>(operationId, cacheKey, entry),
            request,
            cancellationToken);
    }

    public ValueTask<bool> UpdateAsync(string operationId, CacheKey cacheKey, T? value, CancellationToken cancellationToken, ICacheRequestContext? request = null)
    {
        return WithBackpressureAsync(
            CacheOperationNames.Update,
            static (inner, args, context, ct) => inner.UpdateAsync(args.OperationId, args.Key, args.Value, ct, context),
            new UpdateArgs<T>(operationId, cacheKey, value),
            request,
            cancellationToken);
    }

    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private async ValueTask WithBackpressureAsync<TState>(
        string operation,
        Func<IRequestCache<T>, TState, ICacheRequestContext?, CancellationToken, ValueTask> invoke,
        TState state,
        ICacheRequestContext? request,
        CancellationToken cancellationToken)
    {
        var (decision, lease) = await InboundAdmission.AcquireIfNeededAsync(_gate, CacheOperationNames.CacheTransport, operation, _clientIdResolver, request, cancellationToken)
                                                      .ConfigureAwait(false);
        if (!decision.IsAccepted)
            throw ServerOpContract.TooManyRequests(decision.RejectReason ?? "unknown");

        using (lease)
            await invoke(_inner, state, request, cancellationToken).ConfigureAwait(false);
    }

    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    private async ValueTask<TResult> WithBackpressureAsync<TState, TResult>(
        string operation,
        Func<IRequestCache<T>, TState, ICacheRequestContext?, CancellationToken, ValueTask<TResult>> invoke,
        TState state,
        ICacheRequestContext? request,
        CancellationToken cancellationToken)
    {
        var (decision, lease) = await InboundAdmission.AcquireIfNeededAsync(_gate, CacheOperationNames.CacheTransport, operation, _clientIdResolver, request, cancellationToken)
                                                      .ConfigureAwait(false);
        if (!decision.IsAccepted)
            throw ServerOpContract.TooManyRequests(decision.RejectReason ?? "unknown");

        using (lease)
            return await invoke(_inner, state, request, cancellationToken).ConfigureAwait(false);
    }
}
