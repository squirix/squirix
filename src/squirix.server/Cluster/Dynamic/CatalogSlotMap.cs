using System;
using System.Collections.Immutable;
using System.IO;
using Squirix.Server.Attributes;
using Squirix.Transport.Wire;

namespace Squirix.Server.Cluster.Dynamic;

/// <summary>An immutable serving slot map published at a committed catalog revision.</summary>
[Immutable]
internal sealed class CatalogSlotMap
{
    internal CatalogSlotMap(ulong revision, ImmutableArray<CatalogSlotRange> ranges)
    {
        if (revision == 0)
            throw new InvalidDataException("A serving catalog map must have a committed revision.");

        var covered = 0;
        if (!ranges.IsDefault)
        {
            foreach (var range in ranges)
            {
                if (range.Start != covered || range.End <= range.Start || range.End > RedisHashSlot.Count)
                    throw new InvalidDataException("Catalog ranges must be ordered and contiguous.");
                if (range.GroupId == Guid.Empty || range.Epoch == 0)
                    throw new InvalidDataException("A serving slot range must have an owner and an epoch.");

                covered = range.End;
            }
        }

        if (covered != RedisHashSlot.Count)
            throw new InvalidDataException("The serving catalog map must cover every slot.");

        Revision = revision;
        Ranges = ranges;
    }

    internal ulong Revision { get; }

    internal ImmutableArray<CatalogSlotRange> Ranges { get; }

    internal ImmutableArray<CatalogSlotMove> PlanMoves(ImmutableArray<Guid> groups, ReadOnlySpan<CatalogSlotMove> pending, int limit) =>
        CatalogPlacement.Plan(this, groups, pending, limit);

    internal CatalogSlotRange Find(int slot) => Ranges[FindRange(slot)];

    internal CatalogSlotMap Move(int slot, in CatalogSlotRange expected, Guid target, ulong committedRevision)
    {
        if (committedRevision <= Revision)
            throw new InvalidDataException("The catalog revision must increase.");
        if (target == Guid.Empty || target == expected.GroupId)
            throw new InvalidDataException("A slot move requires a different destination group.");

        var index = FindRange(slot);
        var current = Ranges[index];
        if (current.GroupId != expected.GroupId || current.Epoch != expected.Epoch)
            throw new InvalidDataException("The slot owner or epoch changed before the slot move committed.");

        var result = ImmutableArray.CreateBuilder<CatalogSlotRange>(Ranges.Length + 2);
        result.AddRange(Ranges.AsSpan()[..index]);
        if (current.Start < slot)
            AppendAdjacent(result, current with { End = slot });
        AppendAdjacent(result, new CatalogSlotRange(slot, slot + 1, target, checked(current.Epoch + 1)));
        if (slot + 1 < current.End)
            AppendAdjacent(result, current with { Start = slot + 1 });

        var tail = Ranges.AsSpan()[(index + 1)..];
        if (!tail.IsEmpty)
        {
            AppendAdjacent(result, in tail[0]);
            result.AddRange(tail[1..]);
        }

        return new CatalogSlotMap(committedRevision, result.DrainToImmutable());
    }

    internal void ValidateSuccessor(CatalogSlotMap next)
    {
        if (next.Revision <= Revision)
            throw new InvalidDataException("The restored catalog revision must increase.");

        var previousIndex = 0;
        foreach (var nextRange in next.Ranges)
        {
            while (true)
            {
                var previous = Ranges[previousIndex];
                if (nextRange.Epoch < previous.Epoch || (nextRange.Epoch == previous.Epoch && nextRange.GroupId != previous.GroupId))
                    throw new InvalidDataException("The restored catalog map regressed an ownership epoch.");
                if (previous.End >= nextRange.End)
                    break;

                previousIndex++;
            }

            if (Ranges[previousIndex].End == nextRange.End)
                previousIndex++;
        }
    }

    private static void AppendAdjacent(ImmutableArray<CatalogSlotRange>.Builder ranges, in CatalogSlotRange range)
    {
        if (ranges.Count > 0)
        {
            var previous = ranges[^1];
            if (previous.End == range.Start && previous.GroupId == range.GroupId && previous.Epoch == range.Epoch)
            {
                ranges[^1] = previous with { End = range.End };
                return;
            }
        }

        ranges.Add(range);
    }

    private int FindRange(int slot)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(slot);
        ArgumentOutOfRangeException.ThrowIfGreaterThanOrEqual(slot, RedisHashSlot.Count);
        var low = 0;
        var high = Ranges.Length - 1;
        while (low <= high)
        {
            var middle = low + ((high - low) / 2);
            var candidate = Ranges[middle];
            if (slot >= candidate.End)
                low = middle + 1;
            else if (slot < candidate.Start)
                high = middle - 1;
            else
                return middle;
        }

        throw new InvalidOperationException("A serving catalog map must cover every slot.");
    }
}
