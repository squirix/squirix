using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using BenchmarkDotNet.Attributes;
using Squirix.Server.Attributes;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Core;
using Squirix.Server.Node.App;
using Squirix.Server.Node.App.Decorators;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.Utils;

namespace Squirix.Server.Benchmarks;

/// <summary>
/// Cost of the leader re-applying a committed backlog of replica log entries to a journaled local cache, the way start, resync catch-up and
/// readiness do: every entry goes through <see cref="ReplicaGroupApplier" /> on a task started without the execution context.
/// The reported time is per backlog, because the invocation count cannot take a parameter value: divide by <see cref="Backlog" /> for the per-entry cost.
/// </summary>
[MemoryDiagnoser]
[SimpleJob(warmupCount: 1, iterationCount: 3)]
public class ReplicaLeaderReapplyBenchmarks
{
    private ReplicaGroupApplier? _applier;
    private IRequestCache<StoredValue>? _cache;
    private JournalBenchmarkHost? _host;
    private byte[][] _records = [];

    /// <summary>Gets or sets the number of committed entries re-applied per invocation.</summary>
    [Params(64, 512)]
    public int Backlog { get; set; }

    /// <summary>Gets or sets the journal group-commit maximum wait in milliseconds; 0 turns group commit off.</summary>
    [Params(0, 1, 5)]
    public int GroupCommitMaxWaitMs { get; set; }

    /// <summary>Disposes the journal coordinator and temporary data directory.</summary>
    [GlobalCleanup]
    public async Task CleanupAsync()
    {
        _applier = null;
        _cache = null;
        if (_host != null)
            await _host.DisposeAsync().ConfigureAwait(false);
        _host = null;
    }

    /// <summary>Creates an applier whose applied index starts at zero, so each invocation re-applies the whole backlog.</summary>
    [IterationSetup]
    public void IterationSetup() => _applier = new ReplicaGroupApplier(ThrowHelper.Required(_cache, "Benchmark cache was not initialized."), NullLogger.Instance);

    /// <summary>Re-applies the backlog from a task started without the execution context.</summary>
    /// <returns>A task that completes when every entry is applied.</returns>
    /// <exception cref="InvalidOperationException">Thrown when the benchmark was not initialized.</exception>
    [Benchmark]
    public Task ReapplyBacklogAsync()
    {
        var applier = ThrowHelper.Required(_applier, "Benchmark applier was not initialized.");
        var records = _records;
        Task reapply;
        using (ExecutionContext.SuppressFlow())
            reapply = Task.Factory.StartNew(() => ReapplyAsync(applier, records), CancellationToken.None, TaskCreationOptions.DenyChildAttach, TaskScheduler.Default).Unwrap();

        return reapply;
    }

    /// <summary>Creates the journal coordinator, the journaled cache and the pre-encoded backlog for the current parameter set.</summary>
    [GlobalSetup]
    public async Task SetupAsync()
    {
        var options = new PersistenceOptions
        {
            JournalGroupCommitMaxWait = GroupCommitMaxWaitMs == 0 ? null : TimeSpan.FromMilliseconds(GroupCommitMaxWaitMs),
            JournalGroupCommitMaxBatch = 32,
            JournalMaxSegmentMb = 64,
        };
        _host = await JournalBenchmarkHost.CreateAsync("replica-reapply-bench", options, CancellationToken.None).ConfigureAwait(false);
        var cache = new InMemoryCache();
        _cache = new JournalLoggingCacheDecorator<StoredValue>(
            cache,
            _host.Coordinator,
            new DurableMutationExecutor(_host.Coordinator, NullLogger<DurableMutationExecutor>.Instance),
            TimeProvider.System,
            cache);
        var entry = ReplicaCacheApplier.EncodeEntry(new NodeCacheEntry<StoredValue> { Value = StoredValue.FromText("v"), Version = 1 });
        _records = new byte[Backlog][];
        var logIndex = 0UL;
        for (var i = 0; i < _records.Length; i++)
        {
            logIndex++;
            var record = new ReplicaLogRecord(
                logIndex,
                1UL,
                "op-" + NodeInvariantIndexStrings.Format(i),
                "client",
                new byte[] { 1 },
                "user-mutation",
                "bench",
                Encoding.UTF8.GetBytes("k" + NodeInvariantIndexStrings.Format(i)),
                ReplicaMutationKinds.Set,
                entry,
                ReplicaOutcomeCodec.Applied,
                0,
                0,
                0);
            _records[i] = ReplicaLogCodec.Encode(in record);
        }
    }

    private static async Task ReapplyAsync(ReplicaGroupApplier applier, byte[][] records)
    {
        var logIndex = 0UL;
        foreach (var record in records)
        {
            logIndex++;
            await applier.ApplyAsync(logIndex, record, CancellationToken.None).ConfigureAwait(false);
        }
    }

    /// <summary>Memory side of the journaled cache: the decorator under measurement writes the journal frame, this stores the entry.</summary>
    [ThreadSafe]
    private sealed class InMemoryCache : IRequestCache<StoredValue>, ICacheRawReader<StoredValue>
    {
        private readonly ConcurrentDictionary<CacheKey, NodeCacheEntry<StoredValue>> _store = new();

        public ValueTask<NodeCacheEntry<StoredValue>?> GetEntryAsync(CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null)
        {
            var cacheName = cacheKey.Namespace;
            var key = cacheKey.Key;
            return ValueTask.FromResult(_store.GetValueOrDefault(new CacheKey(cacheName, key)));
        }

        public NodeCacheEntry<StoredValue>? GetEntryRaw(CacheKey key, CancellationToken cancellationToken) => _store.GetValueOrDefault(key);

        public ValueTask<NodeCacheValueResult<StoredValue>> GetValueAsync(CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null)
        {
            var cacheName = cacheKey.Namespace;
            var key = cacheKey.Key;
            return ValueTask.FromResult(
                _store.TryGetValue(new CacheKey(cacheName, key), out var entry)
                    ? new NodeCacheValueResult<StoredValue>(true, entry.Value)
                    : new NodeCacheValueResult<StoredValue>(false, default));
        }

        public ValueTask<bool> RemoveAsync(string operationId, CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null)
        {
            var cacheName = cacheKey.Namespace;
            var key = cacheKey.Key;
            return ValueTask.FromResult(_store.TryRemove(new CacheKey(cacheName, key), out _));
        }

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
            _store[new CacheKey(cacheName, key)] = entry;
            return ValueTask.CompletedTask;
        }

        public ValueTask<bool> TouchAsync(string operationId, CacheKey cacheKey, TimeSpan expiration, CancellationToken cancellationToken, ICacheRequestContext? request = null) =>
            ValueTask.FromResult(false);

        public ValueTask<bool> TryAddEntryAsync(
            string operationId,
            CacheKey cacheKey,
            NodeCacheEntry<StoredValue> entry,
            CancellationToken cancellationToken,
            ICacheRequestContext? request = null)
        {
            var cacheName = cacheKey.Namespace;
            var key = cacheKey.Key;
            return ValueTask.FromResult(_store.TryAdd(new CacheKey(cacheName, key), entry));
        }

        public ValueTask<bool> UpdateAsync(string operationId, CacheKey cacheKey, StoredValue value, CancellationToken cancellationToken, ICacheRequestContext? request = null) =>
            ValueTask.FromResult(false);
    }
}
