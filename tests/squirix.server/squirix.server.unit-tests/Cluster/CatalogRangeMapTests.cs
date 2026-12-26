using System;
using System.IO;
using System.Threading.Tasks;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Cluster;

/// <summary>Checks immutable publication of transfers and explicit merges at the edges of the hash space.</summary>
public sealed class CatalogRangeMapTests
{
    private static readonly Guid Cluster = Id(1);
    private static readonly Guid Source = Id(2);
    private static readonly Guid Target = Id(3);
    private static readonly UInt128 End = RangeBoundaryCodec.EndOfSpace;

    /// <summary>Checks that move preserves unselected owners.</summary>
    /// <param name="hash">Hash position to route.</param>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    [Arguments(0UL)]
    [Arguments(4080UL)]
    [Arguments(ulong.MaxValue)]
    public async Task MovePreservesUnselectedOwners(ulong hash)
    {
        var after = (UInt128)hash + 1;
        var selected = new RangeRoute(Id(5), hash, after, Source, 7);
        var original = hash switch
        {
            0 => Create(selected, new RangeRoute(Id(6), 1, End, Source, 7)),
            ulong.MaxValue => Create(new RangeRoute(Id(4), 0, hash, Source, 7), selected),
            _ => Create(new RangeRoute(Id(4), 0, hash, Source, 7), selected, new RangeRoute(Id(6), hash + 1, End, Source, 7)),
        };
        var moved = original;
        var successor = selected with { Id = Id(7), Owner = Target, Epoch = 8 };
        _ = await Assert.That(RangeRouteMap.TryInstall(ref moved, Cluster, 3, 10, [selected], [successor])).IsTrue();
        _ = await Assert.That(moved.Revision).IsEqualTo(10UL);
        _ = await Assert.That(moved.Count).IsEqualTo(original.Count);
        _ = await Assert.That(moved.Lookup(hash)).IsEqualTo(successor);
        _ = await Assert.That(original.Lookup(hash)).IsEqualTo(selected);
        for (var i = 0; i < original.Count; i++)
        {
            if (original[i] != selected)
                _ = await Assert.That(moved[i]).IsEqualTo(original[i]);
        }
    }

    /// <summary>Checks that adjacent moves share one range after explicit merges.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task AdjacentMovesMergeOnlyWhenExplicit()
    {
        var left = new RangeRoute(Id(4), 0, 10, Target, 8);
        var middle = new RangeRoute(Id(5), 10, 11, Source, 7);
        var right = new RangeRoute(Id(6), 11, 20, Target, 8);
        var tail = new RangeRoute(Id(7), 20, End, Target, 9);
        var map = Create(left, middle, right, tail);
        var moved = middle with { Id = Id(8), Owner = Target, Epoch = 8 };
        _ = await Assert.That(RangeRouteMap.TryInstall(ref map, Cluster, 3, 4, [middle], [moved])).IsTrue();
        _ = await Assert.That(map.Count).IsEqualTo(4);
        var first = new RangeRoute(Id(9), 0, 11, Target, 9);
        var combined = new RangeRoute(Id(10), 0, 20, Target, 10);
        _ = await Assert.That(RangeRouteMap.TryInstall(ref map, Cluster, 4, 5, [left, moved], [first])).IsTrue();
        _ = await Assert.That(RangeRouteMap.TryInstall(ref map, Cluster, 5, 6, [first, right], [combined])).IsTrue();
        _ = await Assert.That(map.Count).IsEqualTo(2);
        _ = await Assert.That(map.Lookup(10)).IsEqualTo(combined);
        _ = await Assert.That(map.Lookup(20)).IsEqualTo(tail);
    }

    /// <summary>Checks that rejects overlap or gap.</summary>
    /// <param name="nextStart">Start of the next interval.</param>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    [Arguments(4095UL)]
    [Arguments(4097UL)]
    public async Task RejectsOverlapOrGap(ulong nextStart)
    {
        _ = await Assert.That(RangeRouteMap.TryCreate(
            Cluster,
            3,
            [new RangeRoute(Id(4), 0, 4096, Source, 1), new RangeRoute(Id(5), nextStart, End, Target, 1)],
            out _)).IsFalse();
    }

    /// <summary>Checks that rejects incomplete serving map.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task RejectsIncompleteServingMap() =>
        _ = await Assert.That(RangeRouteMap.TryCreate(Cluster, 3, [new RangeRoute(Id(4), 0, End - 1, Source, 1)], out _)).IsFalse();

    /// <summary>Checks that rejects move with stale epoch.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task RejectsMoveWithStaleEpoch()
    {
        var parent = new RangeRoute(Id(4), 0, End, Source, 7);
        var map = Create(parent);
        var successor = new RangeRoute(Id(5), 0, End, Target, 8);
        _ = await Assert.That(RangeRouteMap.TryInstall(ref map, Cluster, 3, 4, [parent with { Epoch = 6 }], [successor])).IsFalse();
        _ = await Assert.That(map[0]).IsEqualTo(parent);
    }

    /// <summary>Checks that rejects epoch regression.</summary>
    /// <param name="epoch">Range epoch under test.</param>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    [Arguments(6UL)]
    [Arguments(7UL)]
    public async Task RejectsEpochRegression(ulong epoch)
    {
        var left = new RangeRoute(Id(4), 0, 8192, Source, 5);
        var right = new RangeRoute(Id(5), 8192, End, Source, 7);
        var map = Create(left, right);
        _ = await Assert.That(RangeRouteMap.TryInstall(ref map, Cluster, 3, 4, [left, right], [new RangeRoute(Id(6), 0, End, Source, epoch)])).IsFalse();
        _ = await Assert.That(RangeRouteMap.TryInstall(ref map, Cluster, 3, 4, [right], [new RangeRoute(Id(6), 8192, End, Target, epoch)])).IsFalse();
        _ = await Assert.That(map.Revision).IsEqualTo(3UL);
    }

    /// <summary>Checks that rejects revision replay.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task RejectsRevisionReplay()
    {
        var parent = new RangeRoute(Id(4), 0, End, Source, 7);
        var map = Create(parent);
        _ = await Assert.That(RangeRouteMap.TryInstall(ref map, Cluster, 3, 3, [parent], [new RangeRoute(Id(5), 0, End, Target, 8)])).IsFalse();
        _ = await Assert.That(map[0]).IsEqualTo(parent);
    }

    private static RangeRouteMap Create(params RangeRoute[] routes) =>
        RangeRouteMap.TryCreate(Cluster, 3, routes, out var map) ? map : throw new InvalidDataException("Invalid fixture geometry.");

    private static Guid Id(int value) => new(value, 0, 0, new byte[8]);
}
