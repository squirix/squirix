using System;
using System.Collections.Immutable;
using System.Diagnostics.CodeAnalysis;
using System.Threading;

namespace Squirix.Transport.Wire;

internal sealed class RangeRouteMap
{
    private static readonly UInt128 EndOfSpace = (UInt128)ulong.MaxValue + 1;
    private readonly ImmutableHashSet<Guid> _identities;
    private readonly RangeRoute[] _ranges;

    private RangeRouteMap(Guid cluster, ulong revision, RangeRoute[] ranges, ImmutableHashSet<Guid> identities, ImmutableList<RangeRouteEdge> lineage)
    {
        Cluster = cluster;
        Revision = revision;
        _ranges = ranges;
        _identities = identities;
        Lineage = lineage;
    }

    internal Guid Cluster { get; }

    internal int Count => _ranges.Length;

    internal ImmutableList<RangeRouteEdge> Lineage { get; }

    internal ulong Revision { get; }

    internal RangeRoute this[int index] => _ranges[index];

    internal static bool TryCreate(Guid cluster, ulong revision, ReadOnlySpan<RangeRoute> ranges, [NotNullWhen(true)] out RangeRouteMap? map)
    {
        map = null;
        if (cluster == Guid.Empty || revision == 0 || ranges.IsEmpty)
            return false;

        RangeRoute[] snapshot = [.. ranges];
        var ids = ImmutableHashSet.CreateBuilder<Guid>();
        if (!Validate(snapshot, 0, EndOfSpace, 0, ids))
            return false;

        map = new RangeRouteMap(cluster, revision, snapshot, ids.ToImmutable(), []);
        return true;
    }

    internal static bool TryInstall(
        ref RangeRouteMap current,
        Guid cluster,
        ulong baseRevision,
        ulong revision,
        ReadOnlySpan<RangeRoute> parents,
        ReadOnlySpan<RangeRoute> replacements,
        bool splitTransfer = false)
    {
        var before = Volatile.Read(ref current);
        if (cluster != before.Cluster || baseRevision != before.Revision || revision <= baseRevision || parents.Length is < 1 or > 2 || replacements.Length is < 1 or > 2 ||
            parents.Length + replacements.Length > 3)
            return false;

        var first = parents[0];
        var last = parents.Length == 1 ? first : parents[1];
        var index = before.Find(first.Start);
        if (before._ranges.Length - index < parents.Length || before._ranges[index] != first || before._ranges[index + parents.Length - 1] != last || first.Owner != last.Owner)
            return false;

        var next = new RangeRoute[before.Count - parents.Length + replacements.Length];
        var changed = next.AsSpan(index, replacements.Length);
        replacements.CopyTo(changed);
        var ids = before._identities.ToBuilder();
        if (!Validate(changed, first.Start, last.End, Math.Max(first.Epoch, last.Epoch), ids))
            return false;

        if (!ValidOwners(parents, changed, splitTransfer))
            return false;

        before._ranges.AsSpan(0, index).CopyTo(next);
        before._ranges.AsSpan(index + parents.Length).CopyTo(next.AsSpan(index + changed.Length));
        var lineage = before.Lineage.ToBuilder();
        foreach (var parent in before._ranges.AsSpan(index, parents.Length))
            foreach (var successor in changed)
                lineage.Add(new RangeRouteEdge(parent, successor, baseRevision, revision, true));

        var after = new RangeRouteMap(cluster, revision, next, ids.ToImmutable(), lineage.ToImmutable());
        return ReferenceEquals(Interlocked.CompareExchange(ref current, after, before), before);
    }

    /// <summary>
    /// The catalog authenticates the complete view and supplies any IDs retired between observed views.
    /// Overlap across a gap describes ancestry only, never proof of a direct catalog transition.
    /// </summary>
    /// <param name="current">Published map to replace atomically.</param>
    /// <param name="cluster">Identity of the cluster that published the view.</param>
    /// <param name="revision">Revision of the new view.</param>
    /// <param name="ranges">Complete ordered keyspace partition.</param>
    /// <param name="retiredIds">Retired identities excluded from the new partition.</param>
    /// <returns>True if the new view was validated and installed.</returns>
    internal static bool TryRefresh(ref RangeRouteMap current, Guid cluster, ulong revision, ReadOnlySpan<RangeRoute> ranges, ReadOnlySpan<Guid> retiredIds)
    {
        var before = Volatile.Read(ref current);
        if (cluster != before.Cluster || revision <= before.Revision || ranges.IsEmpty)
            return false;

        RangeRoute[] snapshot = [.. ranges];
        var ids = ImmutableHashSet.CreateBuilder<Guid>();
        if (!Validate(snapshot, 0, EndOfSpace, 0, ids))
            return false;

        foreach (var id in retiredIds)
        {
            if (id == Guid.Empty || !ids.Add(id))
                return false;
        }

        var lineage = before.Lineage.ToBuilder();
        if (!before.TryAppendLineage(snapshot, revision, lineage))
            return false;

        ids.UnionWith(before._identities);
        var after = new RangeRouteMap(cluster, revision, snapshot, ids.ToImmutable(), lineage.ToImmutable());
        return ReferenceEquals(Interlocked.CompareExchange(ref current, after, before), before);
    }

    internal RangeRoute Lookup(ulong hash) => _ranges[Find(hash)];

    private static bool ValidOwners(ReadOnlySpan<RangeRoute> parents, ReadOnlySpan<RangeRoute> changed, bool splitTransfer)
    {
        var first = parents[0];
        if (splitTransfer)
        {
            return changed.Length == 2 && changed[0].Owner == first.Owner && changed[1].Owner != first.Owner && first.Epoch <= ulong.MaxValue - 2 &&
                   changed[0].Epoch == first.Epoch + 1 && changed[1].Epoch == first.Epoch + 2;
        }

        var transfer = parents.Length == 1 && changed.Length == 1;
        foreach (var route in changed)
        {
            if (route.Owner != first.Owner != transfer)
                return false;
        }

        return true;
    }

    private static bool Validate(ReadOnlySpan<RangeRoute> routes, ulong start, UInt128 end, ulong epochFloor, ImmutableHashSet<Guid>.Builder ids)
    {
        UInt128 cursor = start;
        foreach (var route in routes)
        {
            if (route.Start != cursor || route.End <= cursor || route.End > end || route.Epoch <= epochFloor || route.Id == Guid.Empty || route.Owner == Guid.Empty ||
                route.Owner == Guid.AllBitsSet || !ids.Add(route.Id))
                return false;

            cursor = route.End;
        }

        return cursor == end;
    }

    private int Find(ulong hash)
    {
        var low = 0;
        var high = _ranges.Length;
        while (high - low > 1)
        {
            var middle = low + ((high - low) / 2);
            if (_ranges[middle].Start <= hash)
                low = middle;
            else
                high = middle;
        }

        return low;
    }

    private bool TryAppendLineage(RangeRoute[] snapshot, ulong revision, ImmutableList<RangeRouteEdge>.Builder lineage)
    {
        var index = 0;
        foreach (var successor in snapshot)
        {
            if (_identities.Contains(successor.Id) && successor != this[index])
                return false;

            if (!TryAppendParents(in successor, revision, lineage, ref index))
                return false;
        }

        return true;
    }

    private bool TryAppendParents(in RangeRoute successor, ulong revision, ImmutableList<RangeRouteEdge>.Builder lineage, ref int index)
    {
        while (true)
        {
            var parent = this[index];
            if (parent != successor)
            {
                if (successor.Epoch <= parent.Epoch)
                    return false;

                lineage.Add(new RangeRouteEdge(parent, successor, Revision, revision, false));
            }

            if (parent.End <= successor.End)
                index++;

            if (parent.End >= successor.End)
                return true;
        }
    }
}
