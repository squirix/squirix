using System;
using System.Collections.Generic;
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

    IAsyncEnumerable<(CacheKey Key, NodeCacheEntry<T> Entry)> EnumerateSlotAsync(int slot, CancellationToken cancellationToken);

    IAsyncEnumerable<CacheKey> EnumerateKeysAsync(int? slot, bool includeExpired, CancellationToken cancellationToken);

    IAsyncEnumerable<CacheKey> EnumerateScanKeysAsync(string cacheName, string afterKey, CancellationToken cancellationToken);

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
