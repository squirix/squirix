using System.Collections.Generic;
using System.Threading;
using Squirix.Server.Core;

namespace Squirix.Server.LocalCache;

/// <summary>Enumerates physical inventory for slot handoff and ordered cluster scans.</summary>
/// <typeparam name="T">The stored value type.</typeparam>
internal interface ILocalCacheSlotInventory<T>
{
    IAsyncEnumerable<(CacheKey Key, NodeCacheEntry<T> Entry)> EnumerateSlotAsync(int slot, CancellationToken cancellationToken);

    IAsyncEnumerable<CacheKey> EnumerateKeysAsync(int? slot, bool includeExpired, CancellationToken cancellationToken);

    IAsyncEnumerable<CacheKey> EnumerateScanKeysAsync(string cacheName, string afterKey, CancellationToken cancellationToken);
}
