using System.Collections.Generic;
using System.Threading;

namespace Squirix.Server.Core;

/// <summary>Enumerates physical inventory for slot handoff and ordered cluster scans.</summary>
/// <typeparam name="T">The stored value type.</typeparam>
internal interface ICacheSlotInventory<T>
{
    IAsyncEnumerable<(CacheKey Key, NodeCacheEntry<T> Entry)> EnumerateSlotAsync(int slot, CancellationToken cancellationToken);

    /// <summary>Enumerates the keys of one physical slot, optionally including expired entries.</summary>
    /// <param name="slot">The slot to enumerate.</param>
    /// <param name="includeExpired">Whether expired entries are included.</param>
    /// <param name="cancellationToken">Cancellation token of the enumeration.</param>
    /// <returns>The keys stored in the slot.</returns>
    IAsyncEnumerable<CacheKey> EnumerateKeysAsync(int slot, bool includeExpired, CancellationToken cancellationToken);

    IAsyncEnumerable<string> EnumerateScanKeysAsync(string cacheName, string afterKey, CancellationToken cancellationToken);
}
