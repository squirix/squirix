using System;
using System.Collections.Frozen;
using System.Collections.Immutable;
using System.Text;
using System.Threading;
using Squirix.Server.Attributes;
using Squirix.Server.Errors;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Transport.Wire;

namespace Squirix.Server.Node.Services;

/// <summary>The source's applied interval fences. The applier publishes a new view before advancing its applied index.</summary>
[ThreadSafe]
internal sealed class ReplicaSourceAuthority
{
    private readonly ISlotEpochAuthority? _epochs;
    private readonly string? _group;
    private View _current = new([]);

    internal ReplicaSourceAuthority(ISlotEpochAuthority? epochs = null, string? group = null)
    {
        _epochs = epochs;
        _group = group;
    }

    internal void Restore(ImmutableArray<ReplicaSourceHandoffSlot> fences) => Volatile.Write(ref _current, new View(fences));

    internal void Apply(ReplicaSourceHandoffRecord command)
    {
        var view = Volatile.Read(ref _current);
        var changed = ReplicaSourceHandoffState.Apply(view.Fences, command);
        if (!changed.Equals(view.Fences))
            Restore(changed);
    }

    internal ReplicaSourceHandoffSlot? Read(int slot) =>
        Volatile.Read(ref _current).BySlot.TryGetValue(slot, out var fence) ? fence : null;

    internal bool RetiresReplay(ulong index, string cacheName, ReadOnlySpan<byte> key)
    {
        var fence = Read(RedisHashSlot.GetSlot(key));
        return fence != null && index < fence.LastPosition.Index &&
               (fence.RetiredAll || fence.RetiredUpper?.IsAfter(HandoffBoundary.FromKey(cacheName, key)) == true);
    }

    internal void RequireServing(string cacheName, string key)
    {
        if (Blocks(cacheName, key))
            throw ServerOpContract.SlotTransferInProgress();
    }

    internal bool Blocks(string cacheName, string key)
    {
        var view = Volatile.Read(ref _current);
        if (view.Fences.IsEmpty)
            return false;

        var slot = RedisHashSlot.GetSlot(key);
        if (!view.BySlot.TryGetValue(slot, out var fence))
            return false;
        if (_group != null && _epochs?.ServesAfter(_group, cacheName, key, slot, fence.Epoch) == true)
            return false;

        if (fence.RetiredAll)
            return true;
        if (fence.RetiredUpper == null && fence.Frozen == null)
            return false;

        var candidate = HandoffBoundary.FromKey(cacheName, Encoding.UTF8.GetBytes(key));
        return fence.RetiredUpper?.IsAfter(candidate) == true ||
               (fence.Frozen is { } active && active.Intent.Lower?.IsAfter(candidate) != true && active.Intent.Upper?.IsAfter(candidate) != false);
    }

    private sealed class View
    {
        internal View(ImmutableArray<ReplicaSourceHandoffSlot> fences)
        {
            Fences = fences;
            BySlot = fences.ToFrozenDictionary(static fence => fence.Slot);
        }

        internal ImmutableArray<ReplicaSourceHandoffSlot> Fences { get; }

        internal FrozenDictionary<int, ReplicaSourceHandoffSlot> BySlot { get; }
    }
}
