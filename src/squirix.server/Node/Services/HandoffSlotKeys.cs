using System.Collections.Generic;
using System.Threading;
using Squirix.Server.Core;

namespace Squirix.Server.Node.Services;

/// <summary>Reads slot-local retirement candidates and keeps the existing scan for other snapshot readers.</summary>
internal static class HandoffSlotKeys
{
    internal static IAsyncEnumerable<CacheKey> EnumerateAsync(ICacheSnapshotReader<StoredValue> snapshot, int slot, CancellationToken token) =>
        snapshot is ICacheOwner<StoredValue> physical
            ? physical.Inventory.EnumerateKeysAsync(slot, true, token)
            : snapshot.EnumerateLiveKeysAsync(token, true);
}
