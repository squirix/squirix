using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Core;
using Squirix.Server.LocalCache;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Transport.Wire;

namespace Squirix.Server.Node.Services;

/// <summary>Reclaims copies written by the retired source generation, including on a host shared with the target.</summary>
internal sealed class ReplicaSourceRetirement
{
    private readonly IReplicaCacheMutations<StoredValue> _local;
    private readonly ILocalCacheSnapshotReader<StoredValue> _entries;

    internal ReplicaSourceRetirement(IReplicaCacheMutations<StoredValue> local, ILocalCacheSnapshotReader<StoredValue> entries)
    {
        _local = local;
        _entries = entries;
    }

    internal static bool RetiredDuringRecovery(
        ImmutableArray<ReplicaSourceHandoffRecord> retirements, ulong mutationIndex, string cacheName, ReadOnlySpan<byte> key)
    {
        if (retirements.IsDefaultOrEmpty)
            return false;

        var slot = RedisHashSlot.GetSlot(key);
        for (var index = retirements.Length - 1; index >= 0 && retirements[index].Position.Index > mutationIndex; index--)
        {
            var retirement = retirements[index];
            if (retirement.Intent.Slot == slot && HandoffInterval.Contains(retirement.Intent, cacheName, key))
                return true;
        }

        return false;
    }

    internal async Task ReclaimAsync(ReplicaSourceHandoffRecord retirement, CancellationToken cancellationToken)
    {
        var through = new ReplicaEntryOrigin(retirement.Intent.Source, retirement.Freeze!.Value.Index);
        var interval = retirement.Intent;
        await foreach (var key in _entries.EnumerateLiveKeysAsync(cancellationToken, true).ConfigureAwait(false))
        {
            if (RedisHashSlot.GetSlot(key.Key) == interval.Slot && HandoffInterval.Contains(interval, key.Namespace, Encoding.UTF8.GetBytes(key.Key)))
                _ = await _local.RemoveAsync(string.Empty, key.Namespace, key.Key, true, cancellationToken, null, through).ConfigureAwait(false);
        }
    }

    internal async Task ReclaimRecoveredAsync(Guid source, ImmutableArray<ReplicaSourceHandoffSlot> fences, CancellationToken cancellationToken)
    {
        if (fences.IsDefaultOrEmpty)
            return;

        var retired = new Dictionary<int, ReplicaSourceHandoffSlot>();
        foreach (var fence in fences)
        {
            if (fence.RetiredAll || fence.RetiredUpper != null)
                retired.Add(fence.Slot, fence);
        }

        if (retired.Count == 0)
            return;

        await foreach (var key in _entries.EnumerateLiveKeysAsync(cancellationToken, true).ConfigureAwait(false))
        {
            if (retired.TryGetValue(RedisHashSlot.GetSlot(key.Key), out var fence) &&
                (fence.RetiredAll || fence.RetiredUpper!.IsAfter(HandoffBoundary.FromKey(key.Namespace, Encoding.UTF8.GetBytes(key.Key)))))
            {
                var through = new ReplicaEntryOrigin(source, fence.LastPosition.Index);
                _ = await _local.RemoveAsync(string.Empty, key.Namespace, key.Key, true, cancellationToken, null, through).ConfigureAwait(false);
            }
        }
    }
}
