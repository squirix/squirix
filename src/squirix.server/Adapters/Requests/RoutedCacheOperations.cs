using System;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Adapters.Wire;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Errors;
using Squirix.Server.Node.Observability;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Serialization.Wire;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Utils;

namespace Squirix.Server.Adapters.Requests;

[Immutable]
internal sealed class RoutedCacheOperations<T>
{
    internal RoutedCacheOperations(
        IInboundEndpointCacheOperations<T> cacheOperations,
        OwnerRouter router,
        OwnerRpcForwarder forwarder,
        bool replicated,
        TimeProvider timeProvider,
        IDistributedCacheAccess? distributedAccess = null,
        IJournalCoordinator? journal = null)
    {
        ArgumentNullException.ThrowIfNull(cacheOperations);
        ArgumentNullException.ThrowIfNull(router);
        ArgumentNullException.ThrowIfNull(forwarder);
        ArgumentNullException.ThrowIfNull(timeProvider);
        Reads = new ReadOperations(cacheOperations, router, forwarder, timeProvider, distributedAccess, replicated);
        Mutations = new MutationOperations(cacheOperations, router, forwarder, replicated, journal);
    }

    internal MutationOperations Mutations { get; }

    internal ReadOperations Reads { get; }

    internal static NodeCacheEntry<T> PrepareDistributed(SetDistributedAsyncRequest request, ReadOnlyMemory<byte> payload, ICacheRequestContext? context)
    {
        var policy = new DistributedCachePolicy(request.HasExpiresUtcTicks ? request.ExpiresUtcTicks : null, request.HasSlidingTicks ? request.SlidingTicks : null);
        long? ttl = request.HasTtlTicks ? request.TtlTicks : null;
        if (!policy.IsValid() || ttl is <= 0)
            throw new ServerCallException(FrameStatus.InvalidArgument, "The distributed cache expiration policy is invalid.");

        var owned = (context as CacheRequestContext)?.TakeDistributedBody();
        var write = new DistributedCacheWrite(in policy, payload.Span, ttl, owned);
        return DistributedCacheWrite.TryGetEnvelope(write.Envelope, out T? value)
            ? new NodeCacheEntry<T>(value, write)
            : throw new ServerCallException(FrameStatus.Internal, "The node cannot store distributed cache values.");
    }

    [Immutable]
    internal sealed class MutationOperations
    {
        private readonly OwnerRpcForwarder _forwarder;
        private readonly MutationHandlers _handlers;
        private readonly OwnerRouter _router;

        internal MutationOperations(
            IInboundEndpointCacheOperations<T> cacheOperations,
            OwnerRouter router,
            OwnerRpcForwarder forwarder,
            bool replicated,
            IJournalCoordinator? journal)
        {
            _router = router;
            _forwarder = forwarder;
            _handlers = new MutationHandlers(cacheOperations, replicated, journal, router.KeyContext);
        }

        internal ValueTask<TryAddAsyncResponse> AddEntryIfAbsentAsync(
            TryAddEntryAsyncRequest request,
            CancellationToken cancellationToken,
            ServerDeadlineBudget? deadlineBudget = null,
            ICacheRequestContext? context = null) => _router.ExecuteAsync(
            request.CacheName,
            request.Key,
            (Adapter: this, Request: request, Context: context),
            static (s, owner, budget, ct) => s.Adapter._forwarder.AddEntryIfAbsentAsync(owner, s.Request, ct, budget, s.Context),
            static (s, ct) => s.Adapter._handlers.AddEntryAsyncCoreAsync(s.Request, ct, s.Context),
            cancellationToken,
            (deadlineBudget, context));

        internal ValueTask<GetOrAddAsyncResponse> GetOrAddAsync(
            GetOrAddAsyncRequest request,
            CancellationToken cancellationToken,
            ServerDeadlineBudget? deadlineBudget = null,
            ICacheRequestContext? context = null) => _router.ExecuteAsync(
            request.CacheName,
            request.Key,
            (Adapter: this, Request: request, Context: context),
            static (s, owner, budget, ct) => s.Adapter._forwarder.GetOrAddAsync(owner, s.Request, ct, budget, s.Context),
            static (s, ct) => s.Adapter._handlers.GetOrAddAsyncCoreAsync(s.Request, ct, s.Context),
            cancellationToken,
            (deadlineBudget, context));

        internal ValueTask<RemoveAsyncResponse> RemoveAsync(
            RemoveAsyncRequest request,
            CancellationToken cancellationToken,
            ServerDeadlineBudget? deadlineBudget = null,
            ICacheRequestContext? context = null) => _router.ExecuteAsync(
            request.CacheName,
            request.Key,
            (Adapter: this, Request: request, Context: context),
            static (s, owner, budget, ct) => s.Adapter._forwarder.RemoveAsync(owner, s.Request, ct, budget, s.Context),
            static (s, ct) => s.Adapter._handlers.RemoveAsyncCoreAsync(s.Request, ct, s.Context),
            cancellationToken,
            (deadlineBudget, context));

        internal ValueTask<RemoveExpirationAsyncResponse> RemoveExpirationAsync(
            RemoveExpirationAsyncRequest request,
            CancellationToken cancellationToken,
            ServerDeadlineBudget? deadlineBudget = null,
            ICacheRequestContext? context = null) => _router.ExecuteAsync(
            request.CacheName,
            request.Key,
            (Adapter: this, Request: request, Context: context),
            static (s, owner, budget, ct) => s.Adapter._forwarder.RemoveExpirationAsync(owner, s.Request, ct, budget, s.Context),
            static (s, ct) => s.Adapter._handlers.RemoveExpirationAsyncCoreAsync(s.Request, ct, s.Context),
            cancellationToken,
            (deadlineBudget, context));

        internal ValueTask<UpdateAsyncResponse> ReplaceEntryIfPresentAsync(
            SetEntryAsyncRequest request,
            CancellationToken cancellationToken,
            ServerDeadlineBudget? deadlineBudget = null,
            ICacheRequestContext? context = null) => _router.ExecuteAsync(
            request.CacheName,
            request.Key,
            (Adapter: this, Request: request, Context: context),
            static (s, owner, budget, ct) => s.Adapter._forwarder.ReplaceEntryIfPresentAsync(owner, s.Request, ct, budget, s.Context),
            static (s, ct) => s.Adapter._handlers.ReplaceEntryIfPresentAsync(s.Request, ct, s.Context),
            cancellationToken,
            (deadlineBudget, context));

        internal ValueTask<SetAsyncResponse> SetDistributedAsync(
            SetDistributedAsyncRequest request,
            CancellationToken cancellationToken,
            ServerDeadlineBudget? deadlineBudget = null,
            ICacheRequestContext? context = null) => _router.ExecuteAsync(
            request.CacheName,
            request.Key,
            (Adapter: this, Request: request, Context: context, OriginalValue: request.Value),
            static (s, owner, budget, ct) =>
            {
                // The first forward takes ownership. A reroute reuses the same owned bytes.
                if (!s.OriginalValue.IsEmpty && s.Request.Value.Equals(s.OriginalValue))
                    s.Request.Value = s.OriginalValue.ToArray();

                return s.Adapter._forwarder.SetDistributedAsync(owner, s.Request, ct, budget, s.Context);
            },
            static (s, ct) => s.Adapter._handlers.SetDistributedAsyncCoreAsync(s.Request, s.Request.Value, ct, s.Context),
            cancellationToken,
            (deadlineBudget, context));

        internal ValueTask<SetAsyncResponse> SetEntryAsync(
            SetEntryAsyncRequest request,
            CancellationToken cancellationToken,
            ServerDeadlineBudget? deadlineBudget = null,
            ICacheRequestContext? context = null) => _router.ExecuteAsync(
            request.CacheName,
            request.Key,
            (Adapter: this, Request: request, Context: context),
            static (s, owner, budget, ct) => s.Adapter._forwarder.SetEntryAsync(owner, s.Request, ct, budget, s.Context),
            static (s, ct) => s.Adapter._handlers.SetEntryAsyncCoreAsync(s.Request, ct, s.Context),
            cancellationToken,
            (deadlineBudget, context));

        internal ValueTask<TouchAsyncResponse> TouchAsync(
            TouchAsyncRequest request,
            CancellationToken cancellationToken,
            ServerDeadlineBudget? deadlineBudget = null,
            ICacheRequestContext? context = null) => _router.ExecuteAsync(
            request.CacheName,
            request.Key,
            (Adapter: this, Request: request, Context: context),
            static (s, owner, budget, ct) => s.Adapter._forwarder.TouchAsync(owner, s.Request, ct, budget, s.Context),
            static (s, ct) => s.Adapter._handlers.TouchAsyncCoreAsync(s.Request, ct, s.Context),
            cancellationToken,
            (deadlineBudget, context));

        internal ValueTask<UpdateAsyncResponse> UpdateAsync(
            UpdateAsyncRequest request,
            CancellationToken cancellationToken,
            ServerDeadlineBudget? deadlineBudget = null,
            ICacheRequestContext? context = null) => _router.ExecuteAsync(
            request.CacheName,
            request.Key,
            (Adapter: this, Request: request, Context: context),
            static (s, owner, budget, ct) => s.Adapter._forwarder.UpdateAsync(owner, s.Request, ct, budget, s.Context),
            static (s, ct) => s.Adapter._handlers.UpdateAsyncCoreAsync(s.Request, ct, s.Context),
            cancellationToken,
            (deadlineBudget, context));

        [Immutable]
        private sealed class MutationHandlers
        {
            private readonly IInboundEndpointCacheOperations<T> _cacheOperations;
            private readonly IJournalCoordinator? _journal;
            private readonly IRoutedKeyContext? _keyValidation;

            private readonly bool _replicated;

            internal MutationHandlers(IInboundEndpointCacheOperations<T> cacheOperations, bool replicated, IJournalCoordinator? journal, IRoutedKeyContext? keyValidation)
            {
                _cacheOperations = cacheOperations;
                _replicated = replicated;
                _journal = journal;
                _keyValidation = keyValidation;
            }

            internal async ValueTask<TryAddAsyncResponse> AddEntryAsyncCoreAsync(
                TryAddEntryAsyncRequest request,
                CancellationToken cancellationToken,
                ICacheRequestContext? context = null)
            {
                var operationId = _replicated ? RpcMutationContracts.RequireOperationId(request.OperationId) : string.Empty;
                if (_journal != null)
                    await _journal.WaitForStartupAsync(cancellationToken).ConfigureAwait(false);

                var cacheName = SquirixServiceAdapterValidation.RequireCacheName(request.CacheName);
                SquirixServiceAdapterValidation.RequireValidCacheKey(request.Key, context ?? _keyValidation);

                var entry = (context as CacheRequestContext)?.Write?.Entry as NodeCacheEntry<T> ?? request.Entry.MapFromWire<T>();
                var added = await _cacheOperations.ForCache(cacheName).TryAddEntryAsync(operationId, request.Key, entry, cancellationToken, context)
                                                  .ConfigureAwait(false);
                return TryAddAsyncResponse.FromResult(added);
            }

            internal async ValueTask<GetOrAddAsyncResponse> GetOrAddAsyncCoreAsync(
                GetOrAddAsyncRequest request,
                CancellationToken cancellationToken,
                ICacheRequestContext? context = null)
            {
                var operationId = _replicated ? RpcMutationContracts.RequireOperationId(request.OperationId) : string.Empty;
                if (_journal != null)
                    await _journal.WaitForStartupAsync(cancellationToken).ConfigureAwait(false);

                var cacheName = SquirixServiceAdapterValidation.RequireCacheName(request.CacheName);
                SquirixServiceAdapterValidation.RequireValidCacheKey(request.Key, context ?? _keyValidation);
                var api = _cacheOperations.ForCache(cacheName);

                // The add runs first, with the operation id: a retry whose RPC record is gone replays the recorded outcome of the add instead
                // of reading the value its first attempt added and answering that nothing was added. An add over a present key without a
                // recorded outcome is refused before it reaches the journal or the replica group.
                var entry = request.Entry.MapFromWire<T>();

                // The response of an add that took effect carries no value and is known before the add is applied.
                var (added, existing) = await api.AddOrGetAsync(operationId, request.Key, entry, cancellationToken, context).ConfigureAwait(false);
                return added
                    ? AddedResponse()
                    : existing.Found switch
                    {
                        false => new GetOrAddAsyncResponse { Added = false, Found = false },
                        _ => new GetOrAddAsyncResponse { Added = false, Found = true, Value = ServerWireMapping.CacheValueToWire(existing.Value) },
                    };
            }

            internal async ValueTask<RemoveAsyncResponse> RemoveAsyncCoreAsync(
                RemoveAsyncRequest request,
                CancellationToken cancellationToken,
                ICacheRequestContext? context = null)
            {
                var operationId = _replicated ? RpcMutationContracts.RequireOperationId(request.OperationId) : string.Empty;
                if (_journal != null)
                    await _journal.WaitForStartupAsync(cancellationToken).ConfigureAwait(false);

                var cacheName = SquirixServiceAdapterValidation.RequireCacheName(request.CacheName);
                SquirixServiceAdapterValidation.RequireValidCacheKey(request.Key, context ?? _keyValidation);

                var result = await _cacheOperations.ForCache(cacheName).RemoveAsync(operationId, request.Key, cancellationToken, context).ConfigureAwait(false);
                return RemoveResponse(result);
            }

            internal async ValueTask<RemoveExpirationAsyncResponse> RemoveExpirationAsyncCoreAsync(
                RemoveExpirationAsyncRequest request,
                CancellationToken cancellationToken,
                ICacheRequestContext? context = null)
            {
                var operationId = _replicated ? RpcMutationContracts.RequireOperationId(request.OperationId) : string.Empty;
                if (_journal != null)
                    await _journal.WaitForStartupAsync(cancellationToken).ConfigureAwait(false);

                var cacheName = SquirixServiceAdapterValidation.RequireCacheName(request.CacheName);
                SquirixServiceAdapterValidation.RequireValidCacheKey(request.Key, context ?? _keyValidation);

                var found = await _cacheOperations.ForCache(cacheName).RemoveExpirationAsync(operationId, request.Key, cancellationToken, context).ConfigureAwait(false);
                return RemoveExpirationAsyncResponse.FromResult(found);
            }

            internal async ValueTask<UpdateAsyncResponse> ReplaceEntryIfPresentAsync(
                SetEntryAsyncRequest request,
                CancellationToken cancellationToken,
                ICacheRequestContext? context = null)
            {
                var operationId = _replicated ? RpcMutationContracts.RequireOperationId(request.OperationId) : string.Empty;
                if (_journal != null)
                    await _journal.WaitForStartupAsync(cancellationToken).ConfigureAwait(false);

                var cacheName = SquirixServiceAdapterValidation.RequireCacheName(request.CacheName);
                SquirixServiceAdapterValidation.RequireValidCacheKey(request.Key, context ?? _keyValidation);
                var replaced = await _cacheOperations.ForCache(cacheName).TryReplaceEntryAsync(operationId, request.Key, request.Entry.MapFromWire<T>(), cancellationToken, context)
                                                     .ConfigureAwait(false);
                return new UpdateAsyncResponse { Updated = replaced };
            }

            internal async ValueTask<SetAsyncResponse> SetDistributedAsyncCoreAsync(
                SetDistributedAsyncRequest request,
                ReadOnlyMemory<byte> payload,
                CancellationToken cancellationToken,
                ICacheRequestContext? context = null)
            {
                var operationId = _replicated ? RpcMutationContracts.RequireOperationId(request.OperationId) : string.Empty;
                if (_journal != null)
                    await _journal.WaitForStartupAsync(cancellationToken).ConfigureAwait(false);

                var cacheName = SquirixServiceAdapterValidation.RequireCacheName(request.CacheName);
                SquirixServiceAdapterValidation.RequireValidCacheKey(request.Key, context ?? _keyValidation);
                var entry = (context as CacheRequestContext)?.Write?.Entry as NodeCacheEntry<T> ?? PrepareDistributed(request, payload, context);
                await _cacheOperations.ForCache(cacheName).SetEntryAsync(operationId, request.Key, entry, cancellationToken, context)
                                      .ConfigureAwait(false);
                return SetAsyncResponse.Instance;
            }

            [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
            internal async ValueTask<SetAsyncResponse> SetEntryAsyncCoreAsync(
                SetEntryAsyncRequest request,
                CancellationToken cancellationToken,
                ICacheRequestContext? context = null)
            {
                var operationId = _replicated ? RpcMutationContracts.RequireOperationId(request.OperationId) : string.Empty;
                if (_journal != null)
                    await _journal.WaitForStartupAsync(cancellationToken).ConfigureAwait(false);

                var cacheName = SquirixServiceAdapterValidation.RequireCacheName(request.CacheName);
                SquirixServiceAdapterValidation.RequireValidCacheKey(request.Key, context ?? _keyValidation);

                var entry = (context as CacheRequestContext)?.Write?.Entry as NodeCacheEntry<T> ?? request.Entry.MapFromWire<T>();
                await _cacheOperations.ForCache(cacheName).SetEntryAsync(operationId, request.Key, entry, cancellationToken, context)
                                      .ConfigureAwait(false);
                return SetAsyncResponse.Instance;
            }

            internal async ValueTask<TouchAsyncResponse> TouchAsyncCoreAsync(TouchAsyncRequest request, CancellationToken cancellationToken, ICacheRequestContext? context = null)
            {
                var operationId = _replicated ? RpcMutationContracts.RequireOperationId(request.OperationId) : string.Empty;
                if (_journal != null)
                    await _journal.WaitForStartupAsync(cancellationToken).ConfigureAwait(false);

                var cacheName = SquirixServiceAdapterValidation.RequireCacheName(request.CacheName);
                SquirixServiceAdapterValidation.RequireValidCacheKey(request.Key, context ?? _keyValidation);

                var found = await _cacheOperations.ForCache(cacheName).TouchAsync(operationId, request.Key, request.Expiration ?? MissingExpiration(), cancellationToken, context)
                                                  .ConfigureAwait(false);
                return TouchAsyncResponse.FromResult(found);
            }

            internal async ValueTask<UpdateAsyncResponse> UpdateAsyncCoreAsync(
                UpdateAsyncRequest request,
                CancellationToken cancellationToken,
                ICacheRequestContext? context = null)
            {
                var operationId = _replicated ? RpcMutationContracts.RequireOperationId(request.OperationId) : string.Empty;
                if (_journal != null)
                    await _journal.WaitForStartupAsync(cancellationToken).ConfigureAwait(false);

                var cacheName = SquirixServiceAdapterValidation.RequireCacheName(request.CacheName);
                SquirixServiceAdapterValidation.RequireValidCacheKey(request.Key, context ?? _keyValidation);

                var cache = _cacheOperations.ForCache(cacheName);
                if (request.ExpectedVersion is not { } expected)
                {
                    var updated = await cache.UpdateAsync(operationId, request.Key, request.Entry.MapFromWire<T>().Value, cancellationToken, context).ConfigureAwait(false);
                    return UpdateAsyncResponse.FromResult(updated);
                }

                if (!_replicated)
                    throw new ServerCallException(FrameStatus.Unimplemented, "Versioned updates require a dynamic replica group.");

                var version = ServerCacheVersion.Decode(expected.Span) ??
                              ThrowHelper.Throw<ReplicaEntryVersion>(new ServerCallException(FrameStatus.InvalidArgument, "Invalid cache entry version."));
                var changed = await cache.TryReplaceEntryAsync(operationId, request.Key, request.Entry.GetValueOrDefault().MapFromWire<T>(version), cancellationToken, context)
                                         .ConfigureAwait(false);
                return UpdateAsyncResponse.FromResult(changed);
            }

            private static GetOrAddAsyncResponse AddedResponse() => new() { Added = true, Found = true };

            private static TimeSpan MissingExpiration() => throw new ServerCallException(FrameStatus.InvalidArgument, "Missing expiration.");

            private static RemoveAsyncResponse RemoveResponse(bool result) => RemoveAsyncResponse.FromResult(result);
        }
    }

    [Immutable]
    internal sealed class ReadOperations
    {
        private readonly IInboundEndpointCacheOperations<T> _cacheOperations;
        private readonly IDistributedCacheAccess? _distributedAccess;
        private readonly OwnerRpcForwarder _forwarder;
        private readonly IRoutedKeyContext? _keyValidation;
        private readonly bool _replicated;
        private readonly OwnerRouter _router;
        private readonly TimeProvider _timeProvider;

        internal ReadOperations(
            IInboundEndpointCacheOperations<T> cacheOperations,
            OwnerRouter router,
            OwnerRpcForwarder forwarder,
            TimeProvider timeProvider,
            IDistributedCacheAccess? distributedAccess,
            bool replicated)
        {
            _cacheOperations = cacheOperations;
            _router = router;
            _forwarder = forwarder;
            _timeProvider = timeProvider;
            _distributedAccess = distributedAccess;
            _replicated = replicated;
            _keyValidation = router.KeyContext;
        }

        internal bool HasSoleOwner => _router.HasSoleOwner;

        internal ValueTask<GetDistributedAsyncResponse> GetDistributedAsync(
            GetDistributedAsyncRequest request,
            CancellationToken cancellationToken,
            ServerDeadlineBudget? deadlineBudget = null,
            ICacheRequestContext? context = null) => _router.ExecuteAsync(
            request.CacheName,
            request.Key,
            (Adapter: this, Request: request, Context: context),
            static (s, owner, budget, ct) => s.Adapter._forwarder.GetDistributedAsync(owner, s.Request, ct, budget, s.Context),
            static async (s, ct) =>
            {
                var payload = await s.Adapter.AccessDistributedLocalAsync(s.Request.OperationId, s.Request.CacheName, s.Request.Key, false, ct, s.Context).ConfigureAwait(false);
                return payload is { } bytes ? new GetDistributedAsyncResponse { Found = true, Value = bytes } : new GetDistributedAsyncResponse();
            },
            cancellationToken,
            (deadlineBudget, context));

        internal ValueTask<GetEntryAsyncResponse> GetEntryAsync(
            GetEntryAsyncRequest request,
            CancellationToken cancellationToken,
            ServerDeadlineBudget? deadlineBudget = null,
            ICacheRequestContext? context = null) => _router.ExecuteAsync(
            request.CacheName,
            request.Key,
            (Adapter: this, Request: request, Context: context),
            static (s, owner, budget, ct) => s.Adapter._forwarder.GetEntryAsync(owner, s.Request, ct, budget, s.Context),
            static (s, ct) => s.Adapter.GetEntryLocalAsync(s.Request, ct, s.Context),
            cancellationToken,
            (deadlineBudget, context));

        internal ValueTask<GetExpirationAsyncResponse> GetExpirationAsync(
            GetExpirationAsyncRequest request,
            CancellationToken cancellationToken,
            ServerDeadlineBudget? deadlineBudget = null,
            ICacheRequestContext? context = null) => _router.ExecuteAsync(
            request.CacheName,
            request.Key,
            (Adapter: this, Request: request, Context: context),
            static (s, owner, budget, ct) => s.Adapter._forwarder.GetExpirationAsync(owner, s.Request, ct, budget, s.Context),
            static (s, ct) => s.Adapter.GetExpirationLocalAsync(s.Request, ct, s.Context),
            cancellationToken,
            (deadlineBudget, context));

        internal ValueTask<GetValueAsyncResponse> GetRespValueAsync(
            GetValueAsyncRequest request,
            CancellationToken cancellationToken,
            ServerDeadlineBudget? deadlineBudget = null,
            ICacheRequestContext? context = null) => GetValueAsync(request, true, deadlineBudget, context, cancellationToken);

        internal async ValueTask<GetValueAsyncResponse> GetRespValueUtf8Async(
            string cacheName,
            Utf8CacheKey key,
            ICacheRequestContext? context,
            CancellationToken cancellationToken)
        {
            _router.EnsureNotFenced();
            var result = await ApiForRequest(cacheName).GetValueUtf8Async(key, cancellationToken, context).ConfigureAwait(false);
            return ToRespValue(result);
        }

        internal ValueTask<GetValueAsyncResponse> GetValueAsync(
            GetValueAsyncRequest request,
            CancellationToken cancellationToken,
            ServerDeadlineBudget? deadlineBudget = null,
            ICacheRequestContext? context = null) => GetValueAsync(request, false, deadlineBudget, context, cancellationToken);

        internal ValueTask<RefreshDistributedAsyncResponse> RefreshDistributedAsync(
            RefreshDistributedAsyncRequest request,
            CancellationToken cancellationToken,
            ServerDeadlineBudget? deadlineBudget = null,
            ICacheRequestContext? context = null) => _router.ExecuteAsync(
            request.CacheName,
            request.Key,
            (Adapter: this, Request: request, Context: context),
            static (s, owner, budget, ct) => s.Adapter._forwarder.RefreshDistributedAsync(owner, s.Request, ct, budget, s.Context),
            static async (s, ct) =>
            {
                _ = await s.Adapter.AccessDistributedLocalAsync(s.Request.OperationId, s.Request.CacheName, s.Request.Key, true, ct, s.Context).ConfigureAwait(false);
                return RefreshDistributedAsyncResponse.Instance;
            },
            cancellationToken,
            (deadlineBudget, context));

        private static GetValueAsyncResponse ToRespValue(NodeCacheValueResult<T> result)
        {
            if (!result.Found)
                return GetValueAsyncResponse.Missing;

            // A hit without a value represents a type mismatch to the RESP adapter.
            if (result.Value is not StoredValue { Kind: StoredValueKind.Binary } value)
                return new GetValueAsyncResponse { Found = true };
            var bytes = value.Memory;

            // RESP appends the reply before reusing the request destination.
            return bytes.Length > EntryLimits.MaxRespBulkBytes
                ? throw new ServerCallException(FrameStatus.OutOfRange, "The cached binary value exceeds the response size limit.")
                : new GetValueAsyncResponse { Found = true, Value = new CacheValue { BinaryValue = bytes } };
        }

        private static GetValueAsyncResponse ToValueResponse(NodeCacheValueResult<T> result) => result.Found
            ? new GetValueAsyncResponse { Found = true, Value = ServerWireMapping.CacheValueToWire(result.Value) }
            : GetValueAsyncResponse.Missing;

        private ValueTask<ReadOnlyMemory<byte>?> AccessDistributedLocalAsync(
            string operationId,
            string cacheName,
            string key,
            bool refresh,
            CancellationToken cancellationToken,
            ICacheRequestContext? context = null)
        {
            var cache = SquirixServiceAdapterValidation.RequireCacheName(cacheName);
            SquirixServiceAdapterValidation.RequireValidCacheKey(key, context ?? _keyValidation);
            var access = _distributedAccess ??
                         ThrowHelper.Throw<IDistributedCacheAccess>(new ServerCallException(FrameStatus.Unimplemented, "Distributed cache access is unavailable."));
            return access.AccessAsync(operationId, cache, key, refresh, cancellationToken, context);
        }

        private ICacheApi<T> ApiForRequest(string cacheName) => _cacheOperations.ForCache(SquirixServiceAdapterValidation.RequireCacheName(cacheName));

        private async ValueTask<GetEntryAsyncResponse> GetEntryLocalAsync(GetEntryAsyncRequest request, CancellationToken cancellationToken, ICacheRequestContext? context = null)
        {
            SquirixServiceAdapterValidation.RequireValidCacheKey(request.Key, context ?? _keyValidation);
            var entry = await ApiForRequest(request.CacheName).GetEntryAsync(request.Key, cancellationToken, context).ConfigureAwait(false);
            if (entry == null)
                return new GetEntryAsyncResponse { Found = false };

            var response = new GetEntryAsyncResponse
            {
                Found = true,
                Entry = entry.MapToWire(false),
                EntryVersion = ServerCacheVersion.Encode(entry.CurrentVersion),
            };
            if (entry.ExpiresUtc != null)
                response.Remaining = entry.RemainingAt(_timeProvider.GetUtcNow().UtcDateTime);

            return response;
        }

        private async ValueTask<GetExpirationAsyncResponse> GetExpirationLocalAsync(
            GetExpirationAsyncRequest request,
            CancellationToken cancellationToken,
            ICacheRequestContext? context = null)
        {
            SquirixServiceAdapterValidation.RequireValidCacheKey(request.Key, context ?? _keyValidation);
            var api = ApiForRequest(request.CacheName);
            if (_replicated)
            {
                var entry = await api.GetEntryAsync(request.Key, cancellationToken, context).ConfigureAwait(false);
                var result = new GetExpirationAsyncResponse { Found = entry != null, HasExpiration = entry?.ExpiresUtc != null };
                if (entry?.ExpiresUtc != null)
                    result.Remaining = entry.RemainingAt(_timeProvider.GetUtcNow().UtcDateTime);
                return result;
            }

            var read = await api.GetValueWithDeadlineAsync(request.Key, cancellationToken, context).ConfigureAwait(false);
            if (!read.Found)
                return new GetExpirationAsyncResponse { Found = false };

            var response = new GetExpirationAsyncResponse { Found = true };
            if (read.ExpiresUtc is not { } expiresUtc)
                return response;

            response.HasExpiration = true;
            response.Remaining = RemainingUntil(expiresUtc);
            return response;
        }

        private ValueTask<GetValueAsyncResponse> GetValueAsync(
            GetValueAsyncRequest request,
            bool resp,
            ServerDeadlineBudget? deadlineBudget,
            ICacheRequestContext? context,
            CancellationToken cancellationToken) => _router.ExecuteAsync(
            request.CacheName,
            request.Key,
            (Adapter: this, Request: request, Context: context, Resp: resp),
            static (s, owner, budget, ct) => s.Adapter._forwarder.GetValueAsync(owner, s.Request, ct, s.Resp, budget, s.Context),
            static (s, ct) => s.Adapter.GetValueLocalAsync(s.Request, s.Resp, ct, s.Context),
            cancellationToken,
            (deadlineBudget, context));

        private async ValueTask<GetValueAsyncResponse> GetValueLocalAsync(
            GetValueAsyncRequest request,
            bool resp,
            CancellationToken cancellationToken,
            ICacheRequestContext? context = null)
        {
            SquirixServiceAdapterValidation.RequireValidCacheKey(request.Key, context ?? _keyValidation);
            var result = await ApiForRequest(request.CacheName).GetValueAsync(request.Key, cancellationToken, context).ConfigureAwait(false);
            return resp ? ToRespValue(result) : ToValueResponse(result);
        }

        /// <summary>Returns the time left before <paramref name="expiresUtc" /> on the server clock, never negative.</summary>
        /// <param name="expiresUtc">The entry deadline.</param>
        /// <returns>The remaining time.</returns>
        private TimeSpan RemainingUntil(DateTime expiresUtc)
        {
            var remaining = expiresUtc - _timeProvider.GetUtcNow().UtcDateTime;
            return remaining > TimeSpan.Zero ? remaining : TimeSpan.Zero;
        }
    }
}
