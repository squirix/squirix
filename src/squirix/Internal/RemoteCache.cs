using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Attributes;
using Squirix.Core;
using Squirix.Internal.Cluster.Observability;
using Squirix.Internal.Cluster.Transport;
using Squirix.Networking.Scurry;
using Squirix.Transport;
using Squirix.Transport.Wire;

namespace Squirix.Internal;

/// <summary>Provides typed cache operations over the remote transport.</summary>
/// <typeparam name="T">Cache value type.</typeparam>
[Immutable]
internal sealed class RemoteCache<T> : IIdentifiedCache<T>
{
    private readonly CoalescingCacheRpc _rpc;
    private readonly ISquirixSerializer _serializer;

    internal RemoteCache(string cacheName, EndpointFailover failover, IClientPool clients, ISquirixSerializer serializer, NativeClusterClient? cluster = null)
    {
        Namespace = CacheName.ParsePublic(cacheName).Canonical;
        ArgumentNullException.ThrowIfNull(serializer);
        _serializer = serializer;
        _rpc = new CoalescingCacheRpc(Namespace, failover, clients, serializer, cluster);
    }

    public string Namespace { get; }

    public async Task AddAsync(string key, T? value, CacheEntryOptions? options = null, CancellationToken cancellationToken = default)
    {
        if (!await TryAddAsync(key, value, options, cancellationToken).ConfigureAwait(false))
            throw new CacheConflictException(key);
    }

    public async Task<CacheEntryResult<T>> GetEntryAsync(string key, CancellationToken cancellationToken = default)
    {
        KeyInputValidator.Validate(key, nameof(key));
        var response = await _rpc.ExecuteAsync(
            key,
            static (client, state, options) => client.GetEntryAsync(new GetEntryAsyncRequest { CacheName = state.CacheName, Key = state.Key }, in options),
            (CacheName: Namespace, Key: key),
            cancellationToken,
            true).ConfigureAwait(false);

        if (!response.Found)
            return new CacheEntryResult<T>(false, null);

        // The server reports the duration remaining so the client can use its own clock for the deadline.
        DateTime? deadline = response.Remaining is { } remaining ? _rpc.RebaseDeadline(remaining) : null;
        var entry = WireMapping.MapWireEntryToCacheEntry<T>(response.Entry, _serializer, deadline);
        return new CacheEntryResult<T>(true, entry)
        {
            VersionToken = response.EntryVersion is { } version ? EntryVersionWire.ToToken(version) : null,
        };
    }

    public async Task<CacheExpirationResult> GetExpirationAsync(string key, CancellationToken cancellationToken = default)
    {
        KeyInputValidator.Validate(key, nameof(key));
        var response = await _rpc.ExecuteAsync(
            key,
            static (client, state, options) => client.GetExpirationAsync(new GetExpirationAsyncRequest { CacheName = state.CacheName, Key = state.Key }, in options),
            (CacheName: Namespace, Key: key),
            cancellationToken,
            true).ConfigureAwait(false);

        if (!response.Found)
            return new CacheExpirationResult(false, false, null);

        if (!response.HasExpiration)
            return new CacheExpirationResult(true, false, null);

        var remaining = WireMapping.ReadDuration(response.Remaining);
        return new CacheExpirationResult(true, true, remaining > TimeSpan.Zero ? remaining : TimeSpan.Zero);
    }

    public Task<CacheValueResult<T>> GetOrAddAsync(
        string key,
        Func<string, CancellationToken, Task<T?>> valueFactory,
        CacheEntryOptions? options = null,
        CancellationToken cancellationToken = default)
    {
        KeyInputValidator.Validate(key, nameof(key));
        ArgumentNullException.ThrowIfNull(valueFactory);

        // Options that can never be written are refused before the factory runs; the lifetime is still measured from to send.
        _ = _rpc.ResolveExpiration(options);
        return _rpc.GetOrCreateFlights().RunAsync(
            key,
            new GetOrAddFlightState(this, key, valueFactory, options),
            static (state, ct) => state.ValueFactory(state.Key, ct),
            static (state, created, ct) => GetOrAddFlightState.SendGetOrAddAsync(state, created, ct),
            cancellationToken);
    }

    public async Task<CacheValueResult<T>> GetValueAsync(string key, CancellationToken cancellationToken = default)
    {
        KeyInputValidator.Validate(key, nameof(key));
        var r = await _rpc.ExecuteAsync(
            key,
            static (client, state, options) => client.GetValueAsync(new GetValueAsyncRequest { CacheName = state.CacheName, Key = state.Key }, in options),
            (CacheName: Namespace, Key: key),
            cancellationToken,
            true).ConfigureAwait(false);

        return r.Found ? new CacheValueResult<T>(true, WireMapping.Read<T>(r.Value, _serializer)) : new CacheValueResult<T>(false, default);
    }

    public async Task<bool> RemoveAsync(string key, CancellationToken cancellationToken = default)
    {
        KeyInputValidator.Validate(key, nameof(key));
        var request = new RemoveAsyncRequest { CacheName = Namespace, Key = key };
        var response = await _rpc.ExecuteAsync(
            key,
            static (client, state, options) => client.RemoveAsync(state, in options),
            request,
            cancellationToken).ConfigureAwait(false);

        return response.Removed;
    }

    public async Task<bool> RemoveExpirationAsync(string key, CancellationToken cancellationToken = default)
    {
        KeyInputValidator.Validate(key, nameof(key));
        var request = new RemoveExpirationAsyncRequest { CacheName = Namespace, Key = key };
        var response = await _rpc.ExecuteAsync(
            key,
            static (client, state, options) => client.RemoveExpirationAsync(state, in options),
            request,
            cancellationToken).ConfigureAwait(false);

        return response.Found;
    }

    public async Task SetAsync(string key, T? value, CacheEntryOptions? options = null, CancellationToken cancellationToken = default)
    {
        var request = _rpc.PrepareSet(key, value, options, string.Empty);

        _ = await _rpc.ExecuteAsync(
            key,
            static (client, state, options) => client.SetEntryAsync(state, in options),
            request,
            cancellationToken).ConfigureAwait(false);
    }

    public async Task SetWithIdentityAsync(
        string key, T? value, CacheEntryOptions? options, string operationId, Action<SetAttempt> observe, CancellationToken cancellationToken)
    {
        var request = _rpc.PrepareSet(key, value, options, operationId);
        _ = await _rpc.ExecuteAsync(key, SendObservedAsync, (request, observe), cancellationToken).ConfigureAwait(false);
        return;

        static async ValueTask<SetAsyncResponse> SendObservedAsync(
            BinaryCacheClient client, (SetEntryAsyncRequest Request, Action<SetAttempt> Observe) state, BinaryCallOptions call)
        {
            var start = Stopwatch.GetTimestamp();
            Exception? failure = null;
            try
            {
                return await client.SetEntryAsync(state.Request, in call).ConfigureAwait(false);
            }
            catch (Exception error)
            {
                failure = error;
                throw;
            }
            finally
            {
                var end = Stopwatch.GetTimestamp();
                var route = call.Direct;
                state.Observe(new SetAttempt(
                    state.Request.CacheName,
                    state.Request.Key,
                    state.Request.OperationId,
                    client.Authority,
                    route?.GroupId,
                    route?.Term,
                    route?.Epoch,
                    route?.Asking ?? false,
                    start,
                    end,
                    failure));
            }
        }
    }

    public async Task<bool> TouchAsync(string key, TimeSpan expiration, CancellationToken cancellationToken = default)
    {
        KeyInputValidator.Validate(key, nameof(key));
        expiration.ThrowIfNegativeOrZero(nameof(expiration), "expiration must be greater than zero.");
        var request = new TouchAsyncRequest { CacheName = Namespace, Key = key, Expiration = expiration };
        var response = await _rpc.ExecuteAsync(
            key,
            static (client, state, options) => client.TouchAsync(state, in options),
            request,
            cancellationToken).ConfigureAwait(false);

        return response.Found;
    }

    public Task<bool> TouchAsync(string key, DateTimeOffset absoluteExpiration, CancellationToken cancellationToken = default)
    {
        var expiration = absoluteExpiration - _rpc.Clock.GetUtcNow();
        expiration.ThrowIfNegativeOrZero(nameof(absoluteExpiration), "expiration must be greater than zero.");
        return TouchAsync(key, expiration, cancellationToken);
    }

    public async Task<bool> TryAddAsync(string key, T? value, CacheEntryOptions? options = null, CancellationToken cancellationToken = default)
    {
        KeyInputValidator.Validate(key, nameof(key));
        var request = _rpc.ToTryAddEntryAsyncRequest(key, value);
        request.Entry = _rpc.WithExpiration(request.Entry, options);

        var response = await _rpc.ExecuteAsync(
            key,
            static (client, state, options) => client.AddEntryIfMissingAsync(state, in options),
            request,
            cancellationToken).ConfigureAwait(false);

        return response.Added;
    }

    public Task<bool> UpdateAsync(string key, T? value, CancellationToken cancellationToken = default) =>
        UpdateCoreAsync(key, value, null, cancellationToken);

    public Task<bool> TryUpdateAsync(string key, T? value, string versionToken, CancellationToken cancellationToken = default) =>
        UpdateCoreAsync(key, value, EntryVersionWire.ParseToken(versionToken), cancellationToken);

    public Task<IReadOnlyList<CacheBatchItemResult<CacheValueResult<T>>>> GetManyAsync(IReadOnlyList<string> keys, CancellationToken cancellationToken = default) =>
        RemoteBatch.RunAsync(keys, static key => key, _rpc.BatchTopologyAsync, this, static (cache, key, token) => cache.GetValueAsync(key, token), cancellationToken);

    public Task<int> RemoveManyAtomicAsync(IReadOnlyList<string> keys, CancellationToken cancellationToken = default) =>
        _rpc.RemoveManyAtomicAsync(keys, cancellationToken);

    public Task<CacheScanPage> ScanAsync(int pageSize, string? cursor = null, CancellationToken cancellationToken = default) =>
        _rpc.ScanAsync(pageSize, cursor, cancellationToken);

    public Task<ImmutableArray<CacheClearGroupResult>> ClearAsync(CancellationToken cancellationToken = default) =>
        _rpc.ClearAsync(cancellationToken);

    public Task<IReadOnlyList<CacheBatchItemResult<bool>>> SetManyAsync(
        IReadOnlyList<KeyValuePair<string, T?>> entries,
        CacheEntryOptions? options = null,
        CancellationToken cancellationToken = default) =>
        RemoteBatch.RunAsync(
            entries,
            static item => item.Key,
            _rpc.BatchTopologyAsync,
            (Cache: this, Options: options),
            static async (state, item, token) =>
            {
                await state.Cache.SetAsync(item.Key, item.Value, state.Options, token).ConfigureAwait(false);
                return true;
            },
            cancellationToken);

    private async Task<bool> UpdateCoreAsync(string key, T? value, ReadOnlyMemory<byte>? expectedVersion, CancellationToken cancellationToken)
    {
        KeyInputValidator.Validate(key, nameof(key));
        var request = new UpdateAsyncRequest
        {
            CacheName = Namespace,
            Key = key,
            Entry = WireMapping.CreateWireEntry(value, _serializer),
            ExpectedVersion = expectedVersion,
        };

        var response = await _rpc.ExecuteAsync(
            key,
            static (client, state, options) => client.UpdateAsync(state, in options),
            request,
            cancellationToken).ConfigureAwait(false);

        return response.Updated;
    }

    [Immutable]
    private sealed record GetOrAddFlightState(RemoteCache<T> Cache, string Key, Func<string, CancellationToken, Task<T?>> ValueFactory, CacheEntryOptions? Options)
    {
        internal static async Task<CacheValueResult<T>> SendGetOrAddAsync(GetOrAddFlightState state, T? created, CancellationToken cancellationToken)
        {
            var cache = state.Cache;
            var request = cache._rpc.ToGetOrAddAsyncRequest(state.Key, created);
            request.Entry = cache._rpc.WithExpiration(request.Entry, state.Options);
            var r = await cache._rpc.ExecuteAsync(
                state.Key,
                static (client, requestState, options) => client.GetOrAddAsync(requestState, in options),
                request,
                cancellationToken).ConfigureAwait(false);

            // An add answers without the value: the caller already holds the instance it created.
            return (r.Added, r.Found) switch
            {
                (true, _) => new CacheValueResult<T>(true, created),
                (false, true) => new CacheValueResult<T>(true, WireMapping.Read<T>(r.Value, cache._serializer)),
                _ => new CacheValueResult<T>(false, default),
            };
        }
    }

    [Immutable]
    internal class RemoteCacheRpc
    {
        private readonly string _cacheName;
        private readonly IClientPool _clients;
        private readonly EndpointFailover _failover;
        private readonly NativeClusterClient? _cluster;
        private readonly ISquirixSerializer _serializer;

        internal RemoteCacheRpc(string cacheName, EndpointFailover failover, IClientPool clients, ISquirixSerializer serializer, NativeClusterClient? cluster = null)
        {
            _cacheName = cacheName;
            ArgumentNullException.ThrowIfNull(failover);
            ArgumentNullException.ThrowIfNull(clients);
            ArgumentNullException.ThrowIfNull(serializer);
            _failover = failover;
            _cluster = cluster;
            _clients = clients;
            _serializer = serializer;
        }

        /// <summary>Gets the client clock absolute expirations are given on.</summary>
        internal TimeProvider Clock => _failover.Clock;

        internal SetEntryAsyncRequest PrepareSet(string key, T? value, CacheEntryOptions? options, string operationId)
        {
            KeyInputValidator.Validate(key, nameof(key));
            var request = ToSetEntryAsyncRequest(key, value);
            request.OperationId = operationId;
            request.Entry = WithExpiration(request.Entry, options);
            return request;
        }

        /// <summary>
        /// Sets the expiration of an already serialized wire entry, measured now on the client clock, so the time spent serializing the value
        /// does not stretch the lifetime; the request is then sent unchanged on every retry.
        /// </summary>
        /// <param name="entry">The wire entry, value already serialized.</param>
        /// <param name="options">The entry options.</param>
        /// <exception cref="ArgumentException">Both an absolute and a relative expiration are set.</exception>
        /// <exception cref="ArgumentOutOfRangeException">The absolute expiration is not in the future on the client clock.</exception>
        /// <returns>The entry with its resolved expiration.</returns>
        internal CacheEntryWire? WithExpiration(CacheEntryWire? entry, CacheEntryOptions? options) =>
            ResolveExpiration(options) is { } expiration && entry is { } present ? present with { Expiration = expiration } : entry;

        /// <summary>Returns the relative expiration to send for <paramref name="options" />, measured now on the client clock.</summary>
        /// <param name="options">The entry options.</param>
        /// <returns>The relative expiration, or <see langword="null" /> for none.</returns>
        /// <exception cref="ArgumentException">Both an absolute and a relative expiration are set.</exception>
        /// <exception cref="ArgumentOutOfRangeException">The absolute expiration is not in the future on the client clock.</exception>
        internal TimeSpan? ResolveExpiration(CacheEntryOptions? options)
        {
            const string message = "Cache entry options cannot specify both Expiration and ExpiresAt; set at most one expiration mechanism.";
            if (options is { Expiration: not null, ExpiresAt: not null })
                throw new ArgumentException(message, nameof(options));

            if (options?.ExpiresAt is not { } expiresAt)
                return options?.Expiration;

            var remaining = expiresAt - Clock.GetUtcNow();
            remaining.ThrowIfNegativeOrZero(nameof(options), "ExpiresAt must be in the future on the client clock.");
            return remaining;
        }

        /// <summary>Turns the time an entry has left into a deadline on the client clock, saturating at the largest date.</summary>
        /// <param name="remaining">The time left reported by the server.</param>
        /// <returns>The deadline on the client clock.</returns>
        internal DateTime RebaseDeadline(TimeSpan remaining)
        {
            var now = Clock.GetUtcNow();
            return remaining >= DateTimeOffset.MaxValue - now ? DateTime.MaxValue : (now + remaining).UtcDateTime;
        }

        internal async Task<int> RemoveManyAtomicAsync(IReadOnlyList<string> keys, CancellationToken token)
        {
            if (_cluster == null)
                throw new NotSupportedException("Enable native cluster routing to perform atomic multi-key removals.");

            ArgumentNullException.ThrowIfNull(keys);
            if (keys.Count is 0 or > AtomicSlotContract.MaximumKeys)
                throw new ArgumentOutOfRangeException(nameof(keys));

            var request = new AtomicRemoveRequest { CacheName = _cacheName };
            for (var i = 0; i < keys.Count; i++)
            {
                var key = keys[i];
                KeyInputValidator.Validate(key, nameof(keys));
                request.Keys.Add(key);
            }

            var result = await _cluster.ExecuteAsync(
                request.Keys[0],
                static (client, change, options) => client.CallAsync(BinaryOperation.AtomicRemove, change, AtomicRemoveResponse.Parser, in options),
                request,
                token,
                atomicKeys: request.Keys).ConfigureAwait(false);
            return int.CreateChecked(result.Removed);
        }

        internal Task<CacheScanPage> ScanAsync(int pageSize, string? cursor, CancellationToken cancellationToken) =>
            _cluster is { } cluster
                ? cluster.Scans.ReadAsync(_cacheName, pageSize, cursor, cancellationToken)
                : throw ScanNotSupported();

        internal Task<ImmutableArray<CacheClearGroupResult>> ClearAsync(CancellationToken cancellationToken) =>
            _cluster is { } cluster
                ? cluster.Scans.ClearAsync(_cacheName, cancellationToken)
                : throw ScanNotSupported();

        internal async ValueTask<NativeClusterTopology?> BatchTopologyAsync(CancellationToken cancellationToken) =>
            _cluster == null ? null : await _cluster.GetBatchTopologyAsync(cancellationToken).ConfigureAwait(false);

        internal ValueTask<TResult> ExecuteAsync<TState, TResult>(
            string key,
            Func<BinaryCacheClient, TState, BinaryCallOptions, ValueTask<TResult>> action,
            TState state,
            CancellationToken cancellationToken,
            bool readOnly = false)
        {
            if (_cluster != null)
                return _cluster.ExecuteAsync(key, action, state, cancellationToken, readOnly);

            if (_failover.SoleEndpoint is not { } node)
                return ExecuteWithFailoverAsync(action, state, cancellationToken);

            ValueTask<TResult> operation;
            try
            {
                operation = ExecuteOnNodeAsync(node, action, state, _failover.BeginOperation(node), cancellationToken, RemoteRpcErrorMapper.Map);
            }
            catch (SquirixTransportException ex)
            {
                RemoteRpcErrorMapper.Map(ex);
                throw;
            }

            return operation;
        }

        internal GetOrAddAsyncRequest ToGetOrAddAsyncRequest(string key, T? value) => new()
        {
            CacheName = _cacheName,
            Key = key,
            Entry = WireMapping.CreateWireEntry(value, _serializer),
        };

        internal SetEntryAsyncRequest ToSetEntryAsyncRequest(string key, T? value) => new()
        {
            CacheName = _cacheName,
            Key = key,
            Entry = WireMapping.CreateWireEntry(value, _serializer),
        };

        internal TryAddEntryAsyncRequest ToTryAddEntryAsyncRequest(string key, T? value) => new()
        {
            CacheName = _cacheName,
            Key = key,
            Entry = WireMapping.CreateWireEntry(value, _serializer),
        };

        private static NotSupportedException ScanNotSupported() => new("Enable native cluster routing to scan or clear a cache.");

        private async ValueTask<TResult> ExecuteWithFailoverAsync<TState, TResult>(
            Func<BinaryCacheClient, TState, BinaryCallOptions, ValueTask<TResult>> action,
            TState state,
            CancellationToken cancellationToken)
        {
            try
            {
                return await _failover.ExecuteAsync(
                    static (node, execution, budget, ct) => execution.Cache.ExecuteOnNodeAsync(node, execution.Action, execution.State, in budget, ct),
                    (Cache: this, Action: action, State: state),
                    cancellationToken).ConfigureAwait(false);
            }
            catch (SquirixTransportException ex)
            {
                RemoteRpcErrorMapper.Map(ex);
                throw;
            }
        }

        private ValueTask<TResult> ExecuteOnNodeAsync<TState, TResult>(
            string nodeId,
            Func<BinaryCacheClient, TState, BinaryCallOptions, ValueTask<TResult>> action,
            TState state,
            in DeadlineBudget budget,
            CancellationToken cancellationToken,
            Action<SquirixTransportException>? onFailure = null)
        {
            var node = _clients.ForNode(nodeId);
            return node.Policy.ExecuteTransportAsync(
                static (execution, token, expires) => execution.Action(
                    execution.Client,
                    execution.State,
                    new BinaryCallOptions(execution.Budget.ForwardDeadlineUtc, token, execution.CallerToken, expires)),
                (Action: action, node.Client, State: state, Budget: budget, CallerToken: cancellationToken),
                budget,
                onFailure,
                cancellationToken);
        }
    }

    private sealed class CoalescingCacheRpc : RemoteCacheRpc
    {
        private KeyedSingleFlight<T?, CacheValueResult<T>>? _getOrAddFlights;

        internal CoalescingCacheRpc(string cacheName, EndpointFailover failover, IClientPool clients, ISquirixSerializer serializer, NativeClusterClient? cluster)
            : base(cacheName, failover, clients, serializer, cluster)
        {
        }

        internal KeyedSingleFlight<T?, CacheValueResult<T>> GetOrCreateFlights() =>
            LazyInitializer.EnsureInitialized(ref _getOrAddFlights, static () => new KeyedSingleFlight<T?, CacheValueResult<T>>());
    }
}
