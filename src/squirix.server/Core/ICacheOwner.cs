using System;
using System.Threading;

namespace Squirix.Server.Core;

/// <summary>The owner-local store used by the server's request, recovery, and maintenance paths.</summary>
/// <typeparam name="T">The stored value type.</typeparam>
internal interface ICacheOwner<T> : ICacheStore<T>, ICacheSnapshotReader<T>
{
    /// <summary>Gets a value indicating whether the cache may operate without its backing store, keeping values resident instead of refusing writes.</summary>
    bool CanOperateWithoutBacking { get; }

    ICacheExpiredKeys ExpiredKeys { get; }

    bool HasCapacity { get; }

    ICacheSlotInventory<T> Inventory { get; }

    ICacheRawReader<T> RawReader { get; }

    ReadOnlyMemory<byte>? AccessDistributed(CacheKey key, bool refresh, CancellationToken cancellationToken);

    bool CanReadWithoutRenewal(NodeCacheEntry<T> entry);

    NodeCacheValueResult<T> GetValueUtf8(string cacheName, in Utf8CacheKey key, CancellationToken cancellationToken);

    /// <summary>Checks membership and selects a local replacement independently of the configured cluster ceiling.</summary>
    /// <param name="key">The requested key.</param>
    /// <param name="group">The group that owns the key.</param>
    /// <returns>The membership result and a possible eviction victim.</returns>
    (bool Exists, CacheKey? Victim) InspectGrant(CacheKey key, string group);

    CacheKey? SelectCapacityVictim(CacheKey key);

    CacheKey? SelectPressureVictim(string group);

    /// <summary>Stores an entry as the apply step of a journaled mutation whose capacity victim was already decided.</summary>
    /// <param name="key">The cache key.</param>
    /// <param name="entry">The entry to store.</param>
    /// <param name="encodedLength">The journal-encoded length of <paramref name="entry" /> when known; <see langword="null" /> to measure.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <param name="victim">The already-decided capacity victim to evict for this insert, when any.</param>
    /// <returns><see langword="true" /> when the entry was stored.</returns>
    bool SetJournaled(CacheKey key, NodeCacheEntry<T> entry, int? encodedLength, CancellationToken cancellationToken, CacheKey? victim = null);

    /// <summary>Stores an entry only when the key is absent, as the apply step of a journaled mutation whose capacity victim was already decided.</summary>
    /// <param name="key">The cache key.</param>
    /// <param name="entry">The entry to store.</param>
    /// <param name="encodedLength">The journal-encoded length of <paramref name="entry" /> when known; <see langword="null" /> to measure.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <param name="victim">The already-decided capacity victim to evict for this insert, when any.</param>
    /// <returns><see langword="true" /> when the entry was stored.</returns>
    bool TryAddJournaled(CacheKey key, NodeCacheEntry<T> entry, int? encodedLength, CancellationToken cancellationToken, CacheKey? victim = null);
}
