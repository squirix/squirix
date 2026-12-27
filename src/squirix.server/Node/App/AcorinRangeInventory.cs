using System;
using System.Collections.Generic;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin;
using Squirix.Server.Core;

namespace Squirix.Server.Node.App;

internal static class AcorinRangeInventory
{
    internal static RangeKeyReader RangeKeys<T>(this NodeCache<T> cache)
    {
        var inventory = cache.Inventory;
        return ReadAsync;

        async IAsyncEnumerable<CacheKey> ReadAsync(ulong start, UInt128 end, [EnumeratorCancellation] CancellationToken token)
        {
            await foreach (var key in inventory.EnumerateRangeKeysAsync(start, end, true, token).ConfigureAwait(false))
                yield return key.ToCore();
        }
    }
}
