using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.IO;
using Squirix.Transport.Wire;

namespace Squirix.Server.Cluster.Dynamic;

/// <summary>Plans bounded equal-weight placement changes against a committed slot map.</summary>
internal static class CatalogPlacement
{
    internal static ImmutableArray<CatalogSlotMove> Plan(
        CatalogSlotMap map,
        ImmutableArray<Guid> groups,
        ReadOnlySpan<CatalogSlotMove> pending,
        int limit)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(limit);
        if (groups.IsDefaultOrEmpty)
            throw new ArgumentException("Placement requires at least one eligible group.", nameof(groups));

        var orderedGroups = groups.Sort();
        var loads = InitialBalance(map, orderedGroups);
        var claimed = ProjectPending(map, loads, pending);
        var result = ImmutableArray.CreateBuilder<CatalogSlotMove>(Math.Min(limit, RedisHashSlot.Count));
        var destination = 0;
        foreach (var range in map.Ranges)
            for (var slot = range.Start; slot < range.End && loads[range.GroupId] > 0 && result.Count < limit; slot++)
            {
                if (claimed.Contains(slot))
                    continue;

                while (destination < orderedGroups.Length && loads[orderedGroups[destination]] >= 0)
                    destination++;
                var target = orderedGroups[destination];
                result.Add(new CatalogSlotMove(slot, range.GroupId, range.Epoch, target));
                loads[range.GroupId]--;
                loads[target]++;
            }

        return result.DrainToImmutable();
    }

    internal static CatalogRangeMove? PlanRange(CatalogSlotMap map, ImmutableArray<Guid> groups, int limit)
    {
        ArgumentOutOfRangeException.ThrowIfGreaterThan(limit, CatalogTransferRange.MaximumLength);
        var moves = Plan(map, groups, [], limit);
        if (moves.IsEmpty)
            return null;

        var first = moves[0];
        var end = first.Slot + 1;
        foreach (ref readonly var next in moves.AsSpan()[1..])
        {
            if (next.Slot != end || next.Source != first.Source || next.Target != first.Target || next.Epoch != first.Epoch)
                break;

            end++;
        }

        return new CatalogRangeMove(new CatalogTransferRange(first.Slot, end), first.Source, first.Target, first.Epoch);
    }

    internal static CatalogRangeMove? PlanAvailableRange(
        CatalogSlotMap map, ImmutableArray<Guid> groups, ImmutableArray<CatalogTransferClaim> pending, int limit, int? diagnosticSlot)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(limit);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(limit, CatalogTransferRange.MaximumLength);
        if (limit == 0)
            return null;

        if (pending.IsEmpty && diagnosticSlot == null)
            return PlanRange(map, groups, limit);

        var ordered = groups.Sort();
        var loads = InitialBalance(map, ordered);
        var busy = new HashSet<Guid>();
        foreach (var claim in pending)
        {
            _ = busy.Add(claim.Source);
            _ = busy.Add(claim.Target);
            loads[claim.Source]--;
            loads[claim.Target]++;
        }

        var target = IdleDestination(ordered, loads, busy);
        if (target == Guid.Empty)
            return null;

        foreach (var range in map.Ranges)
        {
            if (busy.Contains(range.GroupId) || loads[range.GroupId] <= 0)
                continue;

            var start = range.Start;
            var available = range.End - range.Start;
            if (diagnosticSlot is { } selected)
            {
                if (selected < range.Start || selected >= range.End || range.Epoch != 1)
                    continue;

                start = selected;
                available = 1;
            }

            var count = Math.Min(Math.Min(limit, available), Math.Min(loads[range.GroupId], -loads[target]));
            return new CatalogRangeMove(new CatalogTransferRange(start, start + count), range.GroupId, target, range.Epoch);
        }

        return null;
    }

    private static Guid IdleDestination(ImmutableArray<Guid> ordered, Dictionary<Guid, int> loads, HashSet<Guid> busy)
    {
        foreach (var group in ordered)
        {
            if (!busy.Contains(group) && loads[group] < 0)
                return group;
        }

        return Guid.Empty;
    }

    private static Dictionary<Guid, int> InitialBalance(CatalogSlotMap map, ImmutableArray<Guid> orderedGroups)
    {
        var loads = new Dictionary<Guid, int>(orderedGroups.Length);
        for (var i = 0; i < orderedGroups.Length; i++)
        {
            var group = orderedGroups[i];
            if (group == Guid.Empty || !loads.TryAdd(group, -DesiredSlots(i, orderedGroups.Length)))
                throw new ArgumentException("Placement group IDs must be nonempty and distinct.", nameof(orderedGroups));
        }

        foreach (var range in map.Ranges)
        {
            if (!loads.TryGetValue(range.GroupId, out var load))
                throw new InvalidDataException("Placement omitted a group that still owns slots.");

            loads[range.GroupId] = load + range.End - range.Start;
        }

        return loads;
    }

    private static int DesiredSlots(int position, int groups)
    {
        var (equalShare, extra) = Math.DivRem(RedisHashSlot.Count, groups);
        return equalShare + (position < extra ? 1 : 0);
    }

    private static HashSet<int> ProjectPending(
        CatalogSlotMap map,
        Dictionary<Guid, int> loads,
        ReadOnlySpan<CatalogSlotMove> pending)
    {
        var slots = new HashSet<int>(pending.Length);
        foreach (ref readonly var move in pending)
        {
            var owner = map.Find(move.Slot);
            if (owner.GroupId != move.Source || owner.Epoch != move.Epoch ||
                move.Target == move.Source || !loads.TryGetValue(move.Target, out var targetLoad) ||
                !slots.Add(move.Slot))
                throw new InvalidDataException("Pending placement conflicts with the committed slot map.");

            loads[move.Source]--;
            loads[move.Target] = targetLoad + 1;
        }

        return slots;
    }
}
