using System;
using System.Threading.Tasks;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.UnitTests;

/// <summary>Checks publication and replacement of range routing snapshots.</summary>
public sealed class RangeRouteMapTests
{
    private static readonly Guid Cluster = Id(100);
    private static readonly Guid Owner = Id(101);
    private static readonly UInt128 End = (UInt128)ulong.MaxValue + 1;
    private static readonly RangeRoute Left = new(Id(1), 0, 100, Owner, 1);
    private static readonly RangeRoute Right = new(Id(2), 100, End, Owner, 3);

    /// <summary>Checks immutable snapshots at both ends of the hash space.</summary>
    [Test]
    public async Task UnsignedBoundariesUsePrivateSnapshot()
    {
        RangeRoute[] routes = [Left, Right];
        RangeRouteMap map = Create(routes);
        routes[0] = default;
        _ = await Assert.That(map.Lookup(0)).IsEqualTo(Left);
        _ = await Assert.That(map.Lookup(99)).IsEqualTo(Left);
        _ = await Assert.That(map.Lookup(100)).IsEqualTo(Right);
        _ = await Assert.That(map.Lookup(ulong.MaxValue)).IsEqualTo(Right);
    }

    /// <summary>Checks lookup at widened equal cuts for several group counts.</summary>
    [Test]
    public async Task EqualCutsCoverBothSidesOfEachBoundary()
    {
        const ulong Midpoint = 1UL << 63;
        foreach (var count in new[] { 1, 2, 3, 5, 16, 255, 256 })
        {
            var routes = new RangeRoute[count];
            for (var i = 0; i < count; i++)
            {
                var start = (ulong)(End * uint.CreateChecked(i) / uint.CreateChecked(count));
                UInt128 end = End * uint.CreateChecked(i + 1) / uint.CreateChecked(count);
                routes[i] = new RangeRoute(Id(i + 1), start, end, Owner, 1);
            }

            RangeRouteMap map = Create(routes);
            foreach (RangeRoute route in routes)
            {
                _ = await Assert.That(map.Lookup(route.Start)).IsEqualTo(route);
                _ = await Assert.That(map.Lookup((ulong)(route.End - 1))).IsEqualTo(route);
            }

            _ = await Assert.That(map.Lookup(Midpoint)).IsEqualTo(routes[count / 2]);
            _ = await Assert.That(map.Lookup(Midpoint - 1)).IsEqualTo(routes[(count - 1) / 2]);
        }
    }

    /// <summary>Rejects maps without exact disjoint coverage.</summary>
    [Test]
    public async Task RejectsMalformedCompleteViews()
    {
        RangeRoute[][] invalid =
        [
            [],
            [Right],
            [Left],
            [Right, Left],
            [Left, Right with { Start = 99 }],
            [Left, Right with { Start = 101 }],
            [Left, Right with { End = End + 1 }],
            [Left, Right with { End = ulong.MaxValue }],
            [Left, Right with { Id = Left.Id }],
            [Left, Right with { Id = Guid.Empty }],
            [Left, Right with { Owner = Guid.Empty }],
            [Left, Right with { Owner = Guid.AllBitsSet }],
            [Left, Right with { Epoch = 0 }],
            [Left with { End = 0 }, Right with { Start = 0 }],
        ];
        foreach (RangeRoute[] routes in invalid)
            _ = await Assert.That(RangeRouteMap.TryCreate(Cluster, 1, routes, out _)).IsFalse();
    }

    /// <summary>Verifies lineage and preservation of unaffected routes.</summary>
    [Test]
    public async Task ChangesKeepSiblingAndRetireParents()
    {
        RangeRouteMap current = Create([Left, Right]);
        RangeRouteMap original = current;
        RangeRoute a = Left with { Id = Id(3), Epoch = 2, End = 30 };
        RangeRoute b = Left with { Id = Id(4), Epoch = 3, Start = 30 };
        RangeRoute merged = Left with { Id = Id(5), Epoch = 4 };
        RangeRoute moved = merged with { Id = Id(6), Epoch = 5, Owner = Id(102) };
        RangeRoute[] children = [a, b];
        _ = await Assert.That(RangeRouteMap.TryInstall(ref current, Cluster, 1, 2, [Left], children)).IsTrue();
        children[0] = default;
        _ = await Assert.That(original.Lookup(30)).IsEqualTo(Left);
        _ = await Assert.That(current.Lookup(29)).IsEqualTo(a);
        _ = await Assert.That(current.Lookup(30)).IsEqualTo(b);
        _ = await Assert.That(current[2]).IsEqualTo(Right);
        _ = await Assert.That(RangeRouteMap.TryInstall(ref current, Cluster, 2, 3, [a, b], [merged with { Epoch = 3 }])).IsFalse();
        _ = await Assert.That(RangeRouteMap.TryInstall(ref current, Cluster, 2, 3, [a, b], [merged])).IsTrue();
        _ = await Assert.That(RangeRouteMap.TryInstall(ref current, Cluster, 3, 4, [merged], [moved with { Id = Left.Id }])).IsFalse();
        _ = await Assert.That(RangeRouteMap.TryInstall(ref current, Cluster, 3, 4, [merged], [moved])).IsTrue();
        _ = await Assert.That(current.Lookup(30)).IsEqualTo(moved);
        _ = await Assert.That(current[1]).IsEqualTo(Right);
        _ = await Assert.That(current.Revision).IsEqualTo(4UL);
        _ = await Assert.That(original.Lineage.Count).IsEqualTo(0);
        _ = await Assert.That(current.Lineage.Count).IsEqualTo(5);
        _ = await Assert.That(current.Lineage[0]).IsEqualTo(new RangeRouteEdge(Left, a, 1, 2, true));
        _ = await Assert.That(current.Lineage[1]).IsEqualTo(new RangeRouteEdge(Left, b, 1, 2, true));
        _ = await Assert.That(current.Lineage[2]).IsEqualTo(new RangeRouteEdge(a, merged, 2, 3, true));
        _ = await Assert.That(current.Lineage[3]).IsEqualTo(new RangeRouteEdge(b, merged, 2, 3, true));
        _ = await Assert.That(current.Lineage[4]).IsEqualTo(new RangeRouteEdge(merged, moved, 3, 4, true));
    }

    /// <summary>Checks indirect ancestry and rejects reuse after refresh.</summary>
    [Test]
    public async Task RefreshRetainsIdsAndSkippedLineage()
    {
        RangeRouteMap current = Create([Left, Right]);
        RangeRoute moved = Left with { Id = Id(3), Epoch = 2, Owner = Id(102) };
        _ = await Assert.That(RangeRouteMap.TryInstall(ref current, Cluster, 1, 2, [Left], [moved])).IsTrue();
        RangeRoute first = Left with { Id = Id(4), Epoch = 6, End = 150 };
        RangeRoute second = Right with { Id = Id(5), Epoch = 7, Start = 150 };
        RangeRoute[] complete = [first, second];
        _ = await Assert.That(RangeRouteMap.TryRefresh(ref current, Owner, 9, complete, [])).IsFalse();
        _ = await Assert.That(RangeRouteMap.TryRefresh(ref current, Cluster, 2, complete, [])).IsFalse();
        _ = await Assert.That(RangeRouteMap.TryRefresh(ref current, Cluster, 9, complete, [first.Id])).IsFalse();
        _ = await Assert.That(RangeRouteMap.TryRefresh(ref current, Cluster, 9, [first with { Epoch = 3 }, second], [])).IsFalse();
        _ = await Assert.That(RangeRouteMap.TryRefresh(ref current, Cluster, 9, [first with { Id = moved.Id }, second], [])).IsFalse();
        _ = await Assert.That(RangeRouteMap.TryRefresh(ref current, Cluster, 9, complete, [Id(6)])).IsTrue();
        complete[0] = default;
        _ = await Assert.That(current.Lookup(110)).IsEqualTo(first);
        _ = await Assert.That(current.Lineage.Count).IsEqualTo(4);
        _ = await Assert.That(current.Lineage[0]).IsEqualTo(new RangeRouteEdge(Left, moved, 1, 2, true));
        _ = await Assert.That(current.Lineage[1]).IsEqualTo(new RangeRouteEdge(moved, first, 2, 9, false));
        _ = await Assert.That(current.Lineage[2]).IsEqualTo(new RangeRouteEdge(Right, first, 2, 9, false));
        _ = await Assert.That(current.Lineage[3]).IsEqualTo(new RangeRouteEdge(Right, second, 2, 9, false));
        _ = await Assert.That(RangeRouteMap.TryRefresh(ref current, Cluster, 10, [first, second], [])).IsTrue();
        foreach (Guid retired in new[] { Left.Id, moved.Id, Right.Id, Id(6) })
        {
            RangeRoute reused = first with { Id = retired, Owner = Id(102), Epoch = 8 };
            _ = await Assert.That(RangeRouteMap.TryRefresh(ref current, Cluster, 11, [reused, second], [])).IsFalse();
            _ = await Assert.That(RangeRouteMap.TryInstall(ref current, Cluster, 10, 11, [first], [reused])).IsFalse();
        }

        _ = await Assert.That(current.Revision).IsEqualTo(10UL);
        _ = await Assert.That(current.Lineage.Count).IsEqualTo(4);
    }

    /// <summary>Verifies atomic rejection of mismatched or malformed deltas.</summary>
    [Test]
    public async Task InvalidDeltasLeavePublishedViewIntact()
    {
        RangeRouteMap current = Create([Left, Right]);
        RangeRouteMap original = current;
        RangeRoute a = Left with { Id = Id(3), Epoch = 2, End = 30 };
        RangeRoute b = Left with { Id = Id(4), Epoch = 2, Start = 30 };
        _ = await Assert.That(RangeRouteMap.TryInstall(ref current, Owner, 1, 2, [Left], [a, b])).IsFalse();
        _ = await Assert.That(RangeRouteMap.TryInstall(ref current, Cluster, 2, 3, [Left], [a, b])).IsFalse();
        _ = await Assert.That(RangeRouteMap.TryInstall(ref current, Cluster, 1, 1, [Left], [a, b])).IsFalse();
        _ = await Assert.That(RangeRouteMap.TryInstall(ref current, Cluster, 1, 2, [Right, Left], [a])).IsFalse();
        _ = await Assert.That(RangeRouteMap.TryInstall(ref current, Cluster, 1, 2, [Left with { Id = Id(7) }], [a, b])).IsFalse();
        _ = await Assert.That(RangeRouteMap.TryInstall(ref current, Cluster, 1, 2, [Left], [a, b with { Owner = Id(5) }])).IsFalse();
        _ = await Assert.That(RangeRouteMap.TryInstall(ref current, Cluster, 1, 2, [Left], [a, b with { Id = a.Id }])).IsFalse();
        _ = await Assert.That(RangeRouteMap.TryInstall(ref current, Cluster, 1, 2, [Left], [a, b with { Id = Right.Id }])).IsFalse();
        _ = await Assert.That(RangeRouteMap.TryInstall(ref current, Cluster, 1, 2, [Left], [a, b with { Start = 31 }])).IsFalse();
        _ = await Assert.That(RangeRouteMap.TryInstall(ref current, Cluster, 1, 2, [Left], [a, b with { End = 101 }])).IsFalse();
        _ = await Assert.That(ReferenceEquals(current, original)).IsTrue();
    }

    /// <summary>Checks uneven partitions against the independently sorted cuts and rejects both kinds of discontinuity.</summary>
    [Test]
    public async Task RandomCutsAndInvalidSplitDeltas()
    {
        var state = 1285140768UL;
        for (var iteration = 0; iteration < 32; iteration++)
        {
            var cuts = new ulong[2 + int.CreateChecked(NextUInt64(ref state) % 63)];
            for (var i = 1; i < cuts.Length; i++)
                cuts[i] = NextUInt64(ref state);

            Array.Sort(cuts);
            var routes = new RangeRoute[cuts.Length];
            for (var i = 0; i < cuts.Length; i++)
                routes[i] = new RangeRoute(Id(i + 1), cuts[i], i + 1 == cuts.Length ? End : cuts[i + 1], Owner, 1);

            RangeRouteMap map = Create(routes);
            foreach (RangeRoute route in routes)
            {
                _ = await Assert.That(map.Lookup(route.Start)).IsEqualTo(route);
                _ = await Assert.That(map.Lookup((ulong)(route.End - 1))).IsEqualTo(route);
            }

            RangeRoute parent = routes[int.CreateChecked(NextUInt64(ref state) % ulong.CreateChecked(routes.Length))];
            var pivot = (ulong)((parent.Start + parent.End) / 2);
            RangeRoute a = parent with { Id = Id(201), Epoch = 2, End = pivot };
            RangeRoute b = parent with { Id = Id(202), Epoch = 2, Start = pivot };
            RangeRouteMap original = map;
            foreach (var start in new[] { pivot - 1, pivot + 1 })
                _ = await Assert.That(RangeRouteMap.TryInstall(ref map, Cluster, 1, 2, [parent], [a, b with { Start = start }])).IsFalse();

            _ = await Assert.That(ReferenceEquals(map, original)).IsTrue();
            _ = await Assert.That(RangeRouteMap.TryInstall(ref map, Cluster, 1, 2, [parent], [a, b])).IsTrue();
            _ = await Assert.That(map.Lookup(pivot)).IsEqualTo(b);
        }
    }

    /// <summary>Generates reproducible, full-width cuts using SplitMix64.</summary>
    /// <param name="state">Current generator state.</param>
    /// <returns>The next unsigned sample.</returns>
    private static ulong NextUInt64(ref ulong state)
    {
        unchecked
        {
            state += 0x9E3779B97F4A7C15UL;
            var z = state;
            z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9UL;
            z = (z ^ (z >> 27)) * 0x94D049BB133111EBUL;
            return z ^ (z >> 31);
        }
    }

    private static RangeRouteMap Create(RangeRoute[] routes)
    {
        return RangeRouteMap.TryCreate(Cluster, 1, routes, out RangeRouteMap? map)
            ? map
            : throw new InvalidOperationException();
    }

    private static Guid Id(int value) => new(value, 0, 0, new byte[8]);
}
