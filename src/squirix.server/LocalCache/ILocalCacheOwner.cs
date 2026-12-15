using System;
using System.Threading;
using Squirix.Server.Core;

namespace Squirix.Server.LocalCache;

/// <summary>The owner-local store used by the server's request, recovery, and maintenance paths.</summary>
/// <typeparam name="T">The stored value type.</typeparam>
internal interface ILocalCacheOwner<T> : ILocalCache<T>, ILocalCacheSnapshotReader<T>
{
    ILocalCacheExpiredKeys ExpiredKeys { get; }

    ILocalCacheRawReader<T> RawReader { get; }

    bool HasCapacity { get; }

    ILocalCacheSlotInventory<T> Inventory { get; }

    NodeCacheValueResult<T> GetValueUtf8(string cacheName, in Utf8CacheKey key, CancellationToken cancellationToken);

    bool CanReadWithoutRenewal(NodeCacheEntry<T> entry);

    ReadOnlyMemory<byte>? AccessDistributed(CacheKey key, bool refresh, CancellationToken cancellationToken);

    CacheKey? SelectCapacityVictim(CacheKey key);

    CacheKey? SelectPressureVictim(string group);

    bool Upsert(
        CacheKey key,
        NodeCacheEntry<T> entry,
        int? encodedLength,
        WriteKind writeKind,
        CancellationToken cancellationToken,
        CacheKey? victim = null);
}
