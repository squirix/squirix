using System;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Cache;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.Core;
using Squirix.Server.Node.App;

namespace Squirix.Server.UnitTests.Support;

/// <summary>Creates a consumer cache over the Acorin engine for tests outside the engine folder.</summary>
internal static class TestCache
{
    internal static ICacheOwner<T> Create<T>(
        TimeProvider clock,
        IEntrySizeEstimator<T>? estimator = null,
        int? capacity = null,
        bool evictOnMemoryPressure = false,
        EvictionPolicyType policy = EvictionPolicyType.Lru,
        bool committedRecords = false)
    {
        return typeof(T) == typeof(StoredValue)
            ? throw new InvalidOperationException("Use CreateStoredValue for StoredValue caches.")
            : new AcorinCacheAdapter<T>(
                new NodeCache<T>(clock, estimator ?? new EntrySizeEstimator<T>(), Bounds(capacity, evictOnMemoryPressure, policy), Expiry(committedRecords)),
                clock);
    }

    internal static ICacheOwner<StoredValue> CreateStoredValue(
        TimeProvider clock,
        IEntrySizeEstimator<SlotValue>? estimator = null,
        int? capacity = null,
        bool evictOnMemoryPressure = false,
        EvictionPolicyType policy = EvictionPolicyType.Lru,
        bool committedRecords = false) =>
        new AcorinCacheAdapter<StoredValue>(
            new NodeCache<SlotValue>(clock, estimator ?? new EntrySizeEstimator<SlotValue>(), Bounds(capacity, evictOnMemoryPressure, policy), Expiry(committedRecords)),
            clock);

    private static AdmissionBounds? Bounds(int? capacity, bool evictOnMemoryPressure, EvictionPolicyType policy) =>
        capacity == null && !evictOnMemoryPressure
            ? null
            : new AdmissionBounds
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

    private static DeadlineAuthority Expiry(bool committedRecords) =>
        committedRecords ? DeadlineAuthority.CommittedRecords : DeadlineAuthority.LocalClock;
}
