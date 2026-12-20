using System;
using System.Collections.Immutable;
using System.Diagnostics.CodeAnalysis;
using System.Threading;

namespace Squirix.Transport.Wire;

internal sealed class RangeRouteMap
{
    private static readonly UInt128 EndOfSpace = (UInt128)ulong.MaxValue + 1;
    private readonly RangeRoute[] ranges;
    private readonly ImmutableHashSet<Guid> identities;

    private RangeRouteMap(
        Guid cluster,
        ulong revision,
        RangeRoute[] ranges,
        ImmutableHashSet<Guid> identities,
        ImmutableList<RangeRouteEdge> lineage)
    {
        Cluster = cluster;
        Revision = revision;
        this.ranges = ranges;
        this.identities = identities;
        Lineage = lineage;
    }

    internal Guid Cluster { get; }

    internal ulong Revision { get; }

    internal int Count => ranges.Length;

    internal ImmutableList<RangeRouteEdge> Lineage { get; }

    internal RangeRoute this[int index] => ranges[index];

    internal static bool TryCreate(
        Guid cluster,
        ulong revision,
        ReadOnlySpan<RangeRoute> ranges,
        [NotNullWhen(true)] out RangeRouteMap? map)
    {
        map = null;
        if (cluster == Guid.Empty || revision == 0 || ranges.IsEmpty)
        {
            return false;
        }

        RangeRoute[] snapshot = ranges.ToArray();
        var ids = ImmutableHashSet.CreateBuilder<Guid>();
        if (!Validate(snapshot, 0, EndOfSpace, 0, ids))
        {
            return false;
        }

        map = new RangeRouteMap(cluster, revision, snapshot, ids.ToImmutable(), ImmutableList<RangeRouteEdge>.Empty);
        return true;
    }

    // The catalog authenticates the complete view and supplies any IDs retired between observed views.
    // Overlap across a gap describes ancestry only, never proof of a direct catalog transition.
    internal static bool TryRefresh(
        ref RangeRouteMap current,
        Guid cluster,
        ulong revision,
        ReadOnlySpan<RangeRoute> ranges,
        ReadOnlySpan<Guid> retiredIds)
    {
        RangeRouteMap before = Volatile.Read(ref current);
        if (cluster != before.Cluster || revision <= before.Revision || ranges.IsEmpty)
        {
            return false;
        }

        RangeRoute[] snapshot = ranges.ToArray();
        var ids = ImmutableHashSet.CreateBuilder<Guid>();
        if (!Validate(snapshot, 0, EndOfSpace, 0, ids))
        {
            return false;
        }

        foreach (Guid id in retiredIds)
        {
            if (id == Guid.Empty || !ids.Add(id))
            {
                return false;
            }
        }

        var lineage = before.Lineage.ToBuilder();
        int index = 0;
        foreach (RangeRoute successor in snapshot)
        {
            if (before.identities.Contains(successor.Id) && successor != before[index])
            {
                return false;
            }

            while (true)
            {
                RangeRoute parent = before[index];
                if (parent != successor)
                {
                    if (successor.Epoch <= parent.Epoch)
                    {
                        return false;
                    }

                    lineage.Add(new RangeRouteEdge(parent, successor, before.Revision, revision, IsDirect: false));
                }

                if (parent.End <= successor.End)
                {
                    index++;
                }

                if (parent.End >= successor.End)
                {
                    break;
                }
            }
        }

        ids.UnionWith(before.identities);
        var after = new RangeRouteMap(cluster, revision, snapshot, ids.ToImmutable(), lineage.ToImmutable());
        return ReferenceEquals(Interlocked.CompareExchange(ref current, after, before), before);
    }

    internal static bool TryInstall(
        ref RangeRouteMap current,
        Guid cluster,
        ulong baseRevision,
        ulong revision,
        ReadOnlySpan<RangeRoute> parents,
        ReadOnlySpan<RangeRoute> replacements)
    {
        RangeRouteMap before = Volatile.Read(ref current);
        if (cluster != before.Cluster || baseRevision != before.Revision || revision <= baseRevision ||
            parents.Length is < 1 or > 2 || replacements.Length is < 1 or > 2 || parents.Length + replacements.Length > 3)
        {
            return false;
        }

        RangeRoute first = parents[0];
        RangeRoute last = parents.Length == 1 ? first : parents[1];
        int index = before.Find(first.Start);
        if (before.ranges.Length - index < parents.Length || before.ranges[index] != first ||
            before.ranges[index + parents.Length - 1] != last || first.Owner != last.Owner)
        {
            return false;
        }

        RangeRoute[] next = new RangeRoute[before.Count - parents.Length + replacements.Length];
        Span<RangeRoute> changed = next.AsSpan(index, replacements.Length);
        replacements.CopyTo(changed);
        var ids = before.identities.ToBuilder();
        if (!Validate(changed, first.Start, last.End, Math.Max(first.Epoch, last.Epoch), ids))
        {
            return false;
        }

        bool transfer = parents.Length == 1 && changed.Length == 1;
        foreach (RangeRoute route in changed)
        {
            if ((route.Owner != first.Owner) != transfer)
            {
                return false;
            }
        }

        before.ranges.AsSpan(0, index).CopyTo(next);
        before.ranges.AsSpan(index + parents.Length).CopyTo(next.AsSpan(index + changed.Length));
        var lineage = before.Lineage.ToBuilder();
        foreach (RangeRoute parent in before.ranges.AsSpan(index, parents.Length))
        {
            foreach (RangeRoute successor in changed)
            {
                lineage.Add(new RangeRouteEdge(parent, successor, baseRevision, revision, IsDirect: true));
            }
        }

        var after = new RangeRouteMap(cluster, revision, next, ids.ToImmutable(), lineage.ToImmutable());
        return ReferenceEquals(Interlocked.CompareExchange(ref current, after, before), before);
    }

    internal RangeRoute Lookup(ulong hash) => ranges[Find(hash)];

    private static bool Validate(
        ReadOnlySpan<RangeRoute> routes,
        ulong start,
        UInt128 end,
        ulong epochFloor,
        ImmutableHashSet<Guid>.Builder ids)
    {
        UInt128 cursor = start;
        foreach (RangeRoute route in routes)
        {
            if (route.Start != cursor || route.End <= cursor || route.End > end || route.Epoch <= epochFloor ||
                route.Id == Guid.Empty || route.Owner == Guid.Empty || route.Owner == Guid.AllBitsSet || !ids.Add(route.Id))
            {
                return false;
            }

            cursor = route.End;
        }

        return cursor == end;
    }

    private int Find(ulong hash)
    {
        int low = 0;
        int high = ranges.Length;
        while (high - low > 1)
        {
            int middle = low + ((high - low) / 2);
            if (ranges[middle].Start <= hash)
            {
                low = middle;
            }
            else
            {
                high = middle;
            }
        }

        return low;
    }
}
