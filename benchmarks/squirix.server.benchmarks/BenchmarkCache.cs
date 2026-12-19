using System;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Cache;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.Core;
using Squirix.Server.Node.App;

namespace Squirix.Server.Benchmarks;

/// <summary>Creates a consumer cache over the Acorin engine for benchmarks outside the engine measurements.</summary>
internal static class BenchmarkCache
{
    internal static ICacheOwner<T> Create<T>(
        TimeProvider clock,
        int? capacity = null,
        bool evictOnMemoryPressure = false,
        EvictionPolicyType policy = EvictionPolicyType.Lru,
        bool committedRecords = false)
    {
        var nodeCache = new NodeCache<T>(clock, new EntrySizeEstimator<T>(), Bounds(capacity, evictOnMemoryPressure, policy), Expiry(committedRecords));
        var adapter = new AcorinCacheAdapter<T>(nodeCache, clock);
        return typeof(T) == typeof(StoredValue) ? throw new InvalidOperationException("Use CreateStoredValue for StoredValue caches.") : adapter;
    }

    internal static ICacheOwner<StoredValue> CreateStoredValue(
        TimeProvider clock,
        int? capacity = null,
        bool evictOnMemoryPressure = false,
        EvictionPolicyType policy = EvictionPolicyType.Lru,
        bool committedRecords = false)
    {
        var estimator = new EntrySizeEstimator<SlotValue>();
        var cache = new NodeCache<SlotValue>(clock, estimator, Bounds(capacity, evictOnMemoryPressure, policy), Expiry(committedRecords));
        return new AcorinCacheAdapter<StoredValue>(cache, clock);
    }

    private static AdmissionBounds? Bounds(int? capacity, bool evictOnMemoryPressure, EvictionPolicyType policy)
    {
        var bounds = new AdmissionBounds
        {
            Capacity = capacity,
            EvictOnMemoryPressure = evictOnMemoryPressure,
            Policy = policy switch
            {
                EvictionPolicyType.Lru => ReplacementPolicy.Lru,
                EvictionPolicyType.Fifo => ReplacementPolicy.Fifo,
                _ => ReplacementPolicy.Lfu,
            },
        };
        return capacity == null && !evictOnMemoryPressure ? null : bounds;
    }

    private static DeadlineAuthority Expiry(bool committedRecords) => committedRecords ? DeadlineAuthority.CommittedRecords : DeadlineAuthority.LocalClock;
}
