using System.Collections.Generic;
using System.Threading;

namespace Squirix.Server.Core;

/// <summary>Enumerates physical inventory for slot handoff and ordered cluster scans.</summary>
/// <typeparam name="T">The stored value type.</typeparam>
internal interface ICacheSlotInventory<T>
{
    IAsyncEnumerable<(CacheKey Key, NodeCacheEntry<T> Entry)> EnumerateSlotAsync(int slot, CancellationToken cancellationToken);

    IAsyncEnumerable<string> EnumerateScanKeysAsync(string cacheName, string afterKey, CancellationToken cancellationToken);
}
