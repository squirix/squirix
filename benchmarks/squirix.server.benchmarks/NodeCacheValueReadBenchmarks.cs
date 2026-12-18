using System;
using System.Threading;
using System.Threading.Tasks;
using BenchmarkDotNet.Attributes;
using Squirix.Server.Acorin;
using Squirix.Server.Core;
using Squirix.Server.Node.App;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Utils;

namespace Squirix.Server.Benchmarks;

/// <summary>
/// Cost of a value hit through the logical local-cache contract, backed by an unbounded physical cache
/// or a bounded LRU cache. Both paths are expected to allocate nothing per read.
/// </summary>
[MemoryDiagnoser]
public class NodeCacheValueReadBenchmarks
{
    private const int OperationsPerInvoke = 100_000;
    private const int LruCapacity = 2;
    private static readonly CacheKey Key = CacheKey.Default("k");
    private static readonly CacheKey OtherKey = CacheKey.Default("l");
    private RequestCacheAdapter<StoredValue>? _cache;
    private RequestCacheAdapter<StoredValue>? _lruCache;

    /// <summary>Reads the value of the stored entry.</summary>
    /// <returns>The read operation.</returns>
    /// <exception cref="InvalidOperationException">Thrown when the benchmark was not initialized.</exception>
    [Benchmark(OperationsPerInvoke = OperationsPerInvoke)]
    public async Task ValueHitAsync()
    {
        var cache = ThrowHelper.Required(_cache, "Benchmark cache was not initialized.");
        for (var i = 0; i < OperationsPerInvoke; i++)
            _ = await cache.GetValueAsync(new CacheKey(Key.Namespace, Key.Key), CancellationToken.None).ConfigureAwait(false);
    }

    /// <summary>Reads two entries in turn, moving each hit to the front of the LRU eviction order.</summary>
    /// <returns>The read operation.</returns>
    /// <exception cref="InvalidOperationException">Thrown when the benchmark was not initialized.</exception>
    [Benchmark(OperationsPerInvoke = OperationsPerInvoke)]
    public async Task LruValueHitAsync()
    {
        var cache = ThrowHelper.Required(_lruCache, "Benchmark cache was not initialized.");
        for (var i = 0; i < OperationsPerInvoke; i++)
        {
            var key = (i & 1) == 0 ? Key : OtherKey;
            _ = await cache.GetValueAsync(new CacheKey(key.Namespace, key.Key), CancellationToken.None).ConfigureAwait(false);
        }
    }

    /// <summary>Stores the entries the reads hit.</summary>
    /// <returns>The setup operation.</returns>
    [GlobalSetup]
    public async Task SetupAsync()
    {
        var physical = new NodeCache<StoredValue>(TimeProvider.System, new CacheEntrySizeEstimator<StoredValue>());
        _cache = new RequestCacheAdapter<StoredValue>(physical);
        await _cache.SetEntryAsync("setup", new CacheKey(Key.Namespace, Key.Key), Entry(), CancellationToken.None).ConfigureAwait(false);

        var lruPhysical = new NodeCache<StoredValue>(
            TimeProvider.System,
            new CacheEntrySizeEstimator<StoredValue>(),
            new EngineEvictionOptions { Capacity = LruCapacity, Policy = EngineEvictionPolicy.Lru });
        _lruCache = new RequestCacheAdapter<StoredValue>(lruPhysical);
        await _lruCache.SetEntryAsync("setup", new CacheKey(Key.Namespace, Key.Key), Entry(), CancellationToken.None).ConfigureAwait(false);
        await _lruCache.SetEntryAsync("setup", new CacheKey(OtherKey.Namespace, OtherKey.Key), Entry(), CancellationToken.None).ConfigureAwait(false);
    }

    private static NodeCacheEntry<StoredValue> Entry() => new(StoredValue.FromText("v"), 1, null, TimeSpan.FromDays(1));
}
