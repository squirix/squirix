using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using Squirix.Server.Runtime.Contracts;
using Squirix.Transport.Wire;

namespace Squirix.Server.Storage.Replication;

/// <summary>Reduces committed source fence commands to a compact set of per-slot epoch fences.</summary>
internal static class ReplicaSourceHandoffState
{
    internal static ImmutableArray<ReplicaSourceHandoffSlot> Apply(ImmutableArray<ReplicaSourceHandoffSlot> slots, ReplicaSourceHandoffRecord record)
    {
        var offset = IndexOf(slots, record.Intent.Slot);
        var prior = offset >= 0 ? slots[offset] : null;
        if (prior != null && (record.Intent.Epoch < prior.Epoch || !record.Position.Follows(prior.LastPosition)))
            return slots;

        var current = WithinEpoch(prior, record.Intent);
        var changed = Next(current, record);
        return changed == current ? slots : Replace(slots, offset, changed);
    }

    internal static bool Validate(ImmutableArray<ReplicaSourceHandoffSlot> slots, string groupId, ulong through, ulong term)
    {
        if (slots.IsDefaultOrEmpty)
            return slots.IsEmpty;
        if (!Guid.TryParseExact(groupId, "N", out var group))
            return false;

        var seen = new HashSet<int>();
        foreach (var slot in slots)
        {
            if (slot == null || slot.Slot is < 0 or >= RedisHashSlot.Count || !seen.Add(slot.Slot) || !slot.IsValid(group, through, term))
                return false;
        }

        return true;
    }

    private static ReplicaSourceHandoffSlot WithinEpoch(ReplicaSourceHandoffSlot? previous, HandoffInterval intent)
    {
        var empty = new ReplicaSourceHandoffSlot(intent.Slot, intent.Epoch, 0, default);
        return previous == null || (previous.Epoch < intent.Epoch && previous.Frozen == null) ? empty : previous;
    }

    private static ReplicaSourceHandoffSlot Next(ReplicaSourceHandoffSlot current, ReplicaSourceHandoffRecord record)
    {
        var intent = record.Intent;
        return record.Action switch
        {
            _ when intent.Epoch != current.Epoch || current.RetiredAll || intent.AttemptIndex < current.AttemptIndex || intent.Lower != current.RetiredUpper =>
                current,
            ReplicaSourceHandoffAction.Freeze when current.Frozen == null && intent.AttemptIndex > current.AttemptIndex =>
                current with { AttemptIndex = intent.AttemptIndex, LastPosition = record.Position, Frozen = new ReplicaSourceHandoffFence(intent, record.Position) },
            ReplicaSourceHandoffAction.Abort when current.Frozen?.Intent == intent ||
                                                  (current.Frozen == null && intent.AttemptIndex > current.AttemptIndex) =>
                current with { AttemptIndex = intent.AttemptIndex, LastPosition = record.Position, Frozen = null },
            ReplicaSourceHandoffAction.Retire when current.Frozen is { } active && active.Intent == intent && record.Freeze == active.Position =>
                current with { LastPosition = record.Position, Frozen = null, RetiredUpper = intent.Upper, RetiredAll = intent.Upper == null },
            _ => current,
        };
    }

    private static ImmutableArray<ReplicaSourceHandoffSlot> Replace(ImmutableArray<ReplicaSourceHandoffSlot> slots, int offset, ReplicaSourceHandoffSlot next) =>
        offset < 0 ? slots.Add(next) : slots.SetItem(offset, next);

    private static int IndexOf(ImmutableArray<ReplicaSourceHandoffSlot> slots, int slot)
    {
        for (var index = 0; index < slots.Length; index++)
        {
            if (slots[index].Slot == slot)
                return index;
        }

        return -1;
    }
}
