using System.Collections.Generic;
using System.Threading;
using Squirix.Server.Core;
using Squirix.Server.LocalCache;

namespace Squirix.Server.Node.Services;

/// <summary>Reads slot-local retirement candidates and keeps the existing scan for other snapshot readers.</summary>
internal static class HandoffSlotKeys
{
    internal static IAsyncEnumerable<CacheKey> EnumerateAsync(ILocalCacheSnapshotReader<StoredValue> snapshot, int slot, CancellationToken token) =>
        snapshot is ILocalCacheOwner<StoredValue> physical
            ? physical.Inventory.EnumerateKeysAsync(slot, true, token)
            : snapshot.EnumerateLiveKeysAsync(token, true);
}
