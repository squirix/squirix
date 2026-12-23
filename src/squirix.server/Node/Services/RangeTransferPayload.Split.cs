using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Node.App;
using Squirix.Transport.Wire;

namespace Squirix.Server.Node.Services;

internal sealed partial class RangeTransferPayload
{
    internal async Task<bool> HasDistinctHashesAsync(RangeRoute child, ulong barrier, CancellationToken token)
    {
        // Seek past all colliding tuples rather than walking every namespace with that hash.
        var first = await FirstHashAsync(child.Start).ConfigureAwait(false);
        return first != null && first.Value + 1 < child.End &&
            await FirstHashAsync(checked((ulong)(first.Value + 1))).ConfigureAwait(false) != null;

        async Task<UInt128?> FirstHashAsync(ulong start)
        {
            var keys = _inventory(start, child.End, token).GetAsyncEnumerator(token);
            await using var disposeKeys = keys.ConfigureAwait(false);
            if (!await keys.MoveNextAsync().ConfigureAwait(false))
                return null;

            var key = keys.Current;
            var hash = AcorinRangePosition.For(key).Hash;
            var entry = _raw.GetEntryRaw(key, token);
            return hash < start || hash >= child.End || entry?.ReplicaOrigin.IsKnown != true ||
                entry.ReplicaOrigin.Group != child.Owner || entry.ReplicaOrigin.Index >= barrier
                    ? null
                    : hash;
        }
    }
}
