using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin.Index;
using Squirix.Server.Core;
using Squirix.Server.Errors;
using Squirix.Server.Storage.Replication;
using Squirix.Transport.Wire;

namespace Squirix.Server.Node.Services;

internal sealed partial class RangeParticipant
{
    internal async Task<bool> CheckSplitAsync(RangeGeometryRecord fence, CancellationToken token)
    {
        var prefix = Volatile.Read(ref _current);
        if (prefix == null || !SameControl(prefix) || fence.Step != RangeGeometryStep.Fence ||
            fence.Change.Successors.Length != 2 || fence.Group != _group || fence.Cluster != _cluster ||
            prefix.ForkReplay().Geometry(fence.Change.Attempt) is not { } actual ||
            actual.Position != fence.Position || actual.Reservation != fence.Reservation ||
            actual.Step != fence.Step || !actual.Change.SameAs(fence.Change))
            throw ServerOpContract.SlotTransferInProgress();

        // The applied fence serializes both scans with every write affecting this parent.
        var separable = await _payload.HasDistinctHashesAsync(fence.Change.Successors[0], fence.Position.Index, token).ConfigureAwait(false) &&
            await _payload.HasDistinctHashesAsync(fence.Change.Successors[1], fence.Position.Index, token).ConfigureAwait(false);
        if (!SameControl(prefix))
            throw ServerOpContract.SlotTransferInProgress();

        return separable;
    }
}

internal sealed partial class RangeTransferPayload
{
    internal async Task<bool> HasDistinctHashesAsync(RangeRoute child, ulong barrier, CancellationToken token)
    {
        // Seek past all colliding tuples rather than walking every namespace with that hash.
        var first = await FirstHashAsync(child.Start).ConfigureAwait(false);
        if (!first.HasValue || first.Value + 1 >= child.End)
            return false;

        return await FirstHashAsync(checked((ulong)(first.Value + 1))).ConfigureAwait(false) != null;

        async Task<UInt128?> FirstHashAsync(ulong start)
        {
            await foreach (var key in _inventory.EnumerateRangeKeysAsync(start, child.End, true, token).ConfigureAwait(false))
            {
                var hash = RangeKeyInventory.Position.For(key).Hash;
                var entry = _raw.GetEntryRaw(new CacheKey(key.Namespace, key.Key), token);
                if (hash < start || hash >= child.End || entry == null ||
                    !entry.ReplicaOrigin.IsKnown || entry.ReplicaOrigin.Group != child.Owner || entry.ReplicaOrigin.Index >= barrier)
                    return null;

                return hash;
            }

            return null;
        }
    }
}
