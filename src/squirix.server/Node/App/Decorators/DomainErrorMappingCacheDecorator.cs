using System;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Acorin;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Errors;
using Squirix.Server.Node.Observability;
using Squirix.Server.Runtime.Contracts;

namespace Squirix.Server.Node.App.Decorators;

/// <summary>Maps transport-level <see cref="ServerCallException" /> failures from clustered remote calls where a stable normalization exists.</summary>
/// <typeparam name="T">The cache value type.</typeparam>
[Immutable]
internal sealed class DomainErrorMappingCacheDecorator<T> : IRequestCache<T>
{
    private readonly IRequestCache<T> _inner;

    private readonly PressureGate? _pressure;

    internal DomainErrorMappingCacheDecorator(IRequestCache<T> inner, PressureGate? pressure = null)
    {
        ArgumentNullException.ThrowIfNull(inner);
        _inner = inner;
        _pressure = pressure;
    }

    public ValueTask<NodeCacheEntry<T>?> GetEntryAsync(CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null)
    {
        var cacheName = cacheKey.Namespace;
        var key = cacheKey.Key;
        return WithMappingAsync(
        static (inner, args, ct, context) => inner.GetEntryAsync(new CacheKey(args.CacheName, args.Key), ct, context),
        new ReadKeyArgs(cacheName, key),
        request,
        cancellationToken);
    }

    public ValueTask<NodeCacheValueRead<T>> GetValueWithDeadlineAsync(CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null)
    {
        var cacheName = cacheKey.Namespace;
        var key = cacheKey.Key;
        return WithMappingAsync(
        static (inner, args, ct, context) => inner.GetValueWithDeadlineAsync(new CacheKey(args.CacheName, args.Key), ct, context),
        new ReadKeyArgs(cacheName, key),
        request,
        cancellationToken);
    }

    public ValueTask<NodeCacheValueResult<T>> GetValueAsync(CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null)
    {
        var cacheName = cacheKey.Namespace;
        var key = cacheKey.Key;
        return WithMappingAsync(
        static (inner, args, ct, context) => inner.GetValueAsync(new CacheKey(args.CacheName, args.Key), ct, context),
        new ReadKeyArgs(cacheName, key),
        request,
        cancellationToken);
    }

    public ValueTask<NodeCacheValueResult<T>> GetValueUtf8Async(string cacheName, Utf8CacheKey key, CancellationToken cancellationToken, ICacheRequestContext? request = null) => WithMappingAsync(
        static (inner, args, ct, context) => inner.GetValueUtf8Async(args.CacheName, args.Key, ct, context),
        (CacheName: cacheName, Key: key),
        request,
        cancellationToken);

    public ValueTask<bool> RemoveAsync(string operationId, CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null)
    {
        var cacheName = cacheKey.Namespace;
        var key = cacheKey.Key;
        return WithMappingAsync(
        static (inner, args, ct, context) => inner.RemoveAsync(args.OperationId, new CacheKey(args.CacheName, args.Key), ct, context),
        new MutationKeyArgs(operationId, cacheName, key),
        request,
        cancellationToken);
    }

    public ValueTask<bool> RemoveExpirationAsync(string operationId, CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null)
    {
        var cacheName = cacheKey.Namespace;
        var key = cacheKey.Key;
        return WithMappingAsync(
        static (inner, args, ct, context) => inner.RemoveExpirationAsync(args.OperationId, new CacheKey(args.CacheName, args.Key), ct, context),
        new MutationKeyArgs(operationId, cacheName, key),
        request,
        cancellationToken);
    }

    public ValueTask SetEntryAsync(string operationId, CacheKey cacheKey, NodeCacheEntry<T> entry, CancellationToken cancellationToken, ICacheRequestContext? request = null)
    {
        var cacheName = cacheKey.Namespace;
        var key = cacheKey.Key;
        return WithMappingAsync(
        static (inner, args, ct, context) => inner.SetEntryAsync(args.OperationId, new CacheKey(args.CacheName, args.Key), args.Entry, ct, context),
        new SetEntryArgs<T>(operationId, cacheName, key, entry),
        request,
        cancellationToken);
    }

    public ValueTask<bool> TouchAsync(string operationId, CacheKey cacheKey, TimeSpan expiration, CancellationToken cancellationToken, ICacheRequestContext? request = null)
    {
        var cacheName = cacheKey.Namespace;
        var key = cacheKey.Key;
        return WithMappingAsync(
        static (inner, args, ct, context) => inner.TouchAsync(args.OperationId, new CacheKey(args.CacheName, args.Key), args.Expiration, ct, context),
        new TouchArgs(operationId, cacheName, key, expiration),
        request,
        cancellationToken);
    }

    public ValueTask<bool> TryAddEntryAsync(string operationId, CacheKey cacheKey, NodeCacheEntry<T> entry, CancellationToken cancellationToken, ICacheRequestContext? request = null)
    {
        var cacheName = cacheKey.Namespace;
        var key = cacheKey.Key;
        return WithMappingAsync(
        static (inner, args, ct, context) => inner.TryAddEntryAsync(args.OperationId, new CacheKey(args.CacheName, args.Key), args.Entry, ct, context),
        new SetEntryArgs<T>(operationId, cacheName, key, entry),
        request,
        cancellationToken);
    }

    public ValueTask<bool> TryReplaceEntryAsync(string operationId, CacheKey cacheKey, NodeCacheEntry<T> entry, CancellationToken cancellationToken, ICacheRequestContext? request = null)
    {
        var cacheName = cacheKey.Namespace;
        var key = cacheKey.Key;
        return WithMappingAsync(
        static (inner, args, ct, context) => inner.TryReplaceEntryAsync(args.OperationId, new CacheKey(args.CacheName, args.Key), args.Entry, ct, context),
        new SetEntryArgs<T>(operationId, cacheName, key, entry),
        request,
        cancellationToken);
    }

    public ValueTask<NodeCacheAddOrGetResult<T>> AddOrGetAsync(string operationId, CacheKey cacheKey, NodeCacheEntry<T> entry, CancellationToken cancellationToken, ICacheRequestContext? request = null)
    {
        var cacheName = cacheKey.Namespace;
        var key = cacheKey.Key;
        return WithMappingAsync(
            static (inner, args, ct, context) => inner.AddOrGetAsync(args.OperationId, new CacheKey(args.CacheName, args.Key), args.Entry, ct, context),
            new SetEntryArgs<T>(operationId, cacheName, key, entry),
            request,
            cancellationToken);
    }

    public ValueTask<bool> UpdateAsync(string operationId, CacheKey cacheKey, T? value, CancellationToken cancellationToken, ICacheRequestContext? request = null)
    {
        var cacheName = cacheKey.Namespace;
        var key = cacheKey.Key;
        return WithMappingAsync(
        static (inner, args, ct, context) => inner.UpdateAsync(args.OperationId, new CacheKey(args.CacheName, args.Key), args.Value, ct, context),
        new UpdateArgs<T>(operationId, cacheName, key, value),
        request,
        cancellationToken);
    }

    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private async ValueTask WithMappingAsync<TState>(
        Func<IRequestCache<T>, TState, CancellationToken, ICacheRequestContext?, ValueTask> invoke,
        TState state,
        ICacheRequestContext? request,
        CancellationToken cancellationToken)
    {
        try
        {
            await invoke(_inner, state, cancellationToken, request).ConfigureAwait(false);
        }
        catch (ResourceExhaustedException rejection) when (rejection.WasCritical != null && _pressure != null)
        {
            _pressure.ReportLocalRejection(rejection.WasCritical, rejection.IsTryAdd);
            throw;
        }
        catch (EnginePressureException rejection)
        {
            if (rejection.WasCritical != null && _pressure != null)
                _pressure.ReportLocalRejection(rejection.WasCritical, rejection.IsTryAdd);
            throw new ResourceExhaustedException(rejection.Message, rejection, rejection.BackingWriteLimit, rejection.WasCritical, rejection.IsTryAdd);
        }
        catch (EngineDataLossException ex)
        {
            throw new ServerCallException(FrameStatus.DataLoss, ex.Message);
        }
        catch (ServerCallException ex)
        {
            DomainTransportErrorMapper.Map(ex, cancellationToken);
        }
    }

    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    private async ValueTask<TResult> WithMappingAsync<TState, TResult>(
        Func<IRequestCache<T>, TState, CancellationToken, ICacheRequestContext?, ValueTask<TResult>> invoke,
        TState state,
        ICacheRequestContext? request,
        CancellationToken cancellationToken)
    {
        try
        {
            return await invoke(_inner, state, cancellationToken, request).ConfigureAwait(false);
        }
        catch (ResourceExhaustedException rejection) when (rejection.WasCritical != null && _pressure != null)
        {
            _pressure.ReportLocalRejection(rejection.WasCritical, rejection.IsTryAdd);
            throw;
        }
        catch (EnginePressureException rejection)
        {
            if (rejection.WasCritical != null && _pressure != null)
                _pressure.ReportLocalRejection(rejection.WasCritical, rejection.IsTryAdd);
            throw new ResourceExhaustedException(rejection.Message, rejection, rejection.BackingWriteLimit, rejection.WasCritical, rejection.IsTryAdd);
        }
        catch (EngineDataLossException ex)
        {
            throw new ServerCallException(FrameStatus.DataLoss, ex.Message);
        }
        catch (ServerCallException ex)
        {
            DomainTransportErrorMapper.Map(ex, cancellationToken);
            return default;
        }
    }

    /// <summary>
    /// Normalizes selected transport-level <see cref="ServerCallException" /> failures from the logical cache pipeline
    /// (for example mapping caller cancellation to <see cref="OperationCanceledException" />, counter increment
    /// overflow to <see cref="OverflowException" /> when the server uses the stable overflow contract detail,
    /// increment counter type mismatch to <see cref="InvalidOperationException" /> for the stable type-mismatch detail,
    /// and insert explicit version downgrade to <see cref="InvalidOperationException" /> for the stable insert version precondition detail).
    /// </summary>
    /// <remarks>
    ///     <para>
    ///     This mapper intentionally does not convert <see cref="FrameStatus.Unknown" />,
    ///     and does not treat ambiguous outcomes as success.
    ///     </para>
    ///     <para>
    ///     Use <see cref="Map" /> instead of catching and rethrowing <see cref="ServerCallException" /> manually so original stacks
    ///     are preserved via <see cref="ExceptionDispatchInfo" /> when no domain wrapper applies.
    ///     </para>
    /// </remarks>
    private static class DomainTransportErrorMapper
    {
        /// <summary>Applies domain transport error mapping and always throws (never returns normally).</summary>
        /// <param name="ex">The gRPC transport exception from the inner pipeline.</param>
        /// <param name="cancellationToken">The caller cancellation token for the logical operation.</param>
        /// <remarks>
        ///     <para>
        ///     When a stable domain exception is introduced for a specific <see cref="ServerCallException" />, throw it with
        ///     <paramref name="ex" /> as <see cref="Exception.InnerException" /> so the original fault context is preserved.
        ///     </para>
        ///     <para>
        ///     When no mapping applies, the original <see cref="ServerCallException" /> is rethrown with its stack trace preserved.
        ///     </para>
        /// </remarks>
        /// <exception cref="OperationCanceledException">When <paramref name="ex" /> represents caller cancellation.</exception>
        /// <exception cref="OverflowException">When <paramref name="ex" /> represents the stable counter overflow contract.</exception>
        /// <exception cref="InvalidOperationException">
        /// When <paramref name="ex" /> represents the stable increment type-mismatch contract or the stable insert explicit-version precondition
        /// contract.
        /// </exception>
        /// <exception cref="ServerCallException">When no mapping applies; rethrows <paramref name="ex" /> with preserved stack.</exception>
        [DoesNotReturn]
        internal static void Map(ServerCallException ex, CancellationToken cancellationToken)
        {
            ArgumentNullException.ThrowIfNull(ex);

            ThrowIfCallerCancellation(ex, cancellationToken);
            ThrowIfInvalidArgumentContract(ex);
            ThrowIfFailedPreconditionContract(ex);
            ThrowIfPayloadTooLargeContract(ex);
            RethrowOriginal(ex);
        }

        [DoesNotReturn]
        private static void RethrowOriginal(ServerCallException ex) => ExceptionDispatchInfo.Capture(ex).Throw();

        private static void ThrowIfCallerCancellation(ServerCallException ex, CancellationToken cancellationToken)
        {
            if (ServerCancelClassifier.IsCallerCancellation(ex, cancellationToken))
                cancellationToken.ThrowIfCancellationRequested();
        }

        private static void ThrowIfFailedPreconditionContract(ServerCallException ex)
        {
            if (ex.StatusCode != FrameStatus.FailedPrecondition)
                return;

            if (ServerOpContractClassifier.TryGetFailedPreconditionMessage(ex.Message, out var message))
                throw new InvalidOperationException(message, ex);

            if (ServerOpContractClassifier.IsOperationIdReuseMismatchDetail(ex.Message))
                throw new ServerOpIdMismatchException(ex.Message, ex);
        }

        private static void ThrowIfInvalidArgumentContract(ServerCallException ex)
        {
            if (ex.StatusCode != FrameStatus.InvalidArgument)
                return;

            if (ServerOpContract.IsOperationIdRequiredMessage(ex.Message))
                throw ServerOpContract.OperationIdRequired();

            if (ServerOpContract.IsOperationIdInvalidFormatMessage(ex.Message))
                throw ServerOpContract.OperationIdInvalidFormat();

            if (ServerOpContract.IsOperationIdTooLongMessage(ex.Message))
                throw ServerOpContract.OperationIdTooLong();

            throw new ArgumentException(ex.Message, nameof(ex), ex);
        }

        private static void ThrowIfPayloadTooLargeContract(ServerCallException ex)
        {
            if (ex.StatusCode != FrameStatus.ResourceExhausted)
                return;

            var detail = ex.Message;
            if (!detail.StartsWith("Payload size limit is ", StringComparison.Ordinal))
                return;

            throw new SquirixException(SquirixErrorCode.PayloadTooLarge, "PayloadTooLarge", detail);
        }
    }
}
