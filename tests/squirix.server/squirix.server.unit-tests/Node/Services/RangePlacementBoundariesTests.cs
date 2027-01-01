using System;
using System.Threading.Tasks;
using Squirix.Server.Node.Services;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Checks range placement boundaries.</summary>
public sealed class RangePlacementBoundariesTests
{
    private static readonly RangeRoute Route = new(new Guid(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1), 0, RangeBoundaryCodec.EndOfSpace, new Guid(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2), 1);

    /// <summary>Checks that dominant resource changes median without inventing neighbors.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task DominantResourceShiftsMedian()
    {
        var load = new RangeLoadBins(Route.Start, Route.End);
        for (ulong i = 0; i < 8; i++)
            for (var j = 0; j < 20; j++)
                load.Observe(i << 56, j < 10, i == 7 ? 5 : 1);

        var row = Demand(load);
        ulong[] requests = [4UL << 56, 3UL << 56, 5UL << 56];
        ulong[] bytes = [6UL << 56, 5UL << 56];
        _ = await Assert.That(RangePlacementBoundaries.Select(in Route, row, false, stackalloc ulong[RangePlacementBoundaries.MaximumCuts]).SequenceEqual(requests)).IsTrue();
        Array.Reverse(row.Bins);
        _ = await Assert.That(RangePlacementBoundaries.Select(in Route, row, false, stackalloc ulong[RangePlacementBoundaries.MaximumCuts]).SequenceEqual(requests)).IsTrue();
        _ = await Assert.That(RangePlacementBoundaries.Select(in Route, row, true, stackalloc ulong[RangePlacementBoundaries.MaximumCuts]).SequenceEqual(bytes)).IsTrue();
        _ = await Assert.That(row.Bins[0].Hash).IsEqualTo(7UL << 56);
    }

    /// <summary>Checks that refuse single hot hash and an unresolved dominant bin.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task RejectHotHashOrAmbiguousBin()
    {
        var load = new RangeLoadBins(0, RangeBoundaryCodec.EndOfSpace);
        for (var i = 0; i < 100; i++)
            load.Observe(i < 60 ? 0 : ulong.CreateChecked(i) << 56, false, 1);

        var row = Demand(load);
        _ = await Assert.That(RangePlacementBoundaries.Select(in Route, row, false, stackalloc ulong[RangePlacementBoundaries.MaximumCuts]).Length).IsEqualTo(0);

        // Two distinct extrema still allow one hash to hold 59 of the 60 samples.
        row.Bins[0] = row.Bins[0] with { Last = 1 };
        _ = await Assert.That(RangePlacementBoundaries.Select(in Route, row, true, stackalloc ulong[RangePlacementBoundaries.MaximumCuts]).Length).IsEqualTo(0);
    }

    /// <summary>Checks that permuted high cardinality replay refuses gaps collisions and wrong owner.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task ReplayRejectsGapsCollisionsAndBadOwner()
    {
        var load = new RangeLoadBins(0, RangeBoundaryCodec.EndOfSpace);
        for (ulong i = 0; i < 101; i++)
            load.Observe(i << 56, true, 10);
        var row = Demand(load);

        // Either side of the midpoint has equal cost. Prefer the smaller unsigned hash.
        _ = await Assert.That(RangePlacementBoundaries.Select(in Route, row, false, stackalloc ulong[RangePlacementBoundaries.MaximumCuts])[0]).IsEqualTo(50UL << 56);
        _ = await Assert.That(RangePlacementBoundaries.Select(in Route, row with { Writes = 102 }, false, stackalloc ulong[RangePlacementBoundaries.MaximumCuts]).Length).IsEqualTo(0);
        _ = await Assert.That(RangePlacementBoundaries.Select(in Route, row with { ClientBytes = 1009 }, true, stackalloc ulong[RangePlacementBoundaries.MaximumCuts]).Length).IsEqualTo(0);
        _ = await Assert.That(RangePlacementBoundaries.Select(in Route, row with { Group = Guid.Empty }, true, stackalloc ulong[RangePlacementBoundaries.MaximumCuts]).Length).IsEqualTo(0);
        row.Bins[0] = row.Bins[0] with { Hash = row.Bins[1].Hash, Last = row.Bins[1].Hash };
        _ = await Assert.That(RangePlacementBoundaries.Select(in Route, row, false, stackalloc ulong[RangePlacementBoundaries.MaximumCuts]).Length).IsEqualTo(0);
    }

    /// <summary>Checks that two multihash bins prove two distinct witnesses per side.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task TwoBinsProveDistinctWitnesses()
    {
        var load = new RangeLoadBins(0, RangeBoundaryCodec.EndOfSpace);
        for (var i = 0; i < 25; i++)
        {
            load.Observe(0, false, 1);
            load.Observe(1, false, 1);
            load.Observe(ulong.MaxValue - 1, true, 1);
            load.Observe(ulong.MaxValue, true, 1);
        }

        var row = Demand(load);
        _ = await Assert.That(row.Bins.Length).IsEqualTo(2);
        var (length, first) = SelectFirst(row);
        _ = await Assert.That(length).IsEqualTo(1);
        _ = await Assert.That(first).IsEqualTo(ulong.MaxValue - 1);
        row.Bins[0] = row.Bins[0] with { Last = 0 };
        _ = await Assert.That(RangePlacementBoundaries.Select(in Route, row, true, stackalloc ulong[RangePlacementBoundaries.MaximumCuts]).Length).IsEqualTo(0);
    }

    private static (int Length, ulong First) SelectFirst(RangeDemand row)
    {
        var selected = RangePlacementBoundaries.Select(in Route, row, true, stackalloc ulong[RangePlacementBoundaries.MaximumCuts]);
        return (selected.Length, selected[0]);
    }

    private static RangeDemand Demand(RangeLoadBins load)
    {
        var bins = load.Snapshot();
        long reads = 0, writes = 0, bytes = 0;
        foreach (var bin in bins)
        {
            reads += bin.Reads;
            writes += bin.Writes;
            bytes += bin.Bytes;
        }

        return new RangeDemand(Route.Owner, Route.Id, reads, writes, bytes, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, [], []) { Bins = bins };
    }
}
