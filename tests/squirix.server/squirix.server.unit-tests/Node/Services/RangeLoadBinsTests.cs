using System;
using System.Threading.Tasks;
using Squirix.Server.Node.Services;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>AR38. Separate resource weights share stable, observed boundaries regardless of sample order.</summary>
public sealed class RangeLoadBinsTests
{
    private static readonly UInt128 End = (UInt128)1 << 64;

    [Test]
    public async Task MoreThanSixtyFourHashesRetainEveryResourceWeightAcrossTheFullSpace()
    {
        var ascending = new RangeLoadBins(0, End);
        var descending = new RangeLoadBins(0, End);
        for (int i = 0; i < 1024; i++)
        {
            Add(ascending, i);
            Add(descending, 1023 - i);
        }

        var bins = ascending.Snapshot();
        _ = await Assert.That(bins.Length).IsEqualTo(256);
        _ = await Assert.That(bins.AsSpan().SequenceEqual(descending.Snapshot())).IsTrue();
        for (int i = 0; i < bins.Length; i++)
        {
            ulong first = (ulong)i << 56;
            ulong last = i == 255 ? ulong.MaxValue : first + (3UL << 54);
            _ = await Assert.That(bins[i]).IsEqualTo(new RangeLoadBin(first, last, 2, 2, 202, 100));
        }

        static void Add(RangeLoadBins window, int i)
        {
            ulong hash = i == 1023 ? ulong.MaxValue : (ulong)i << 54;
            bool write = (i & 1) != 0;
            window.Observe(hash, write, write ? 100 : 1);
        }
    }

    [Test]
    public async Task NonAlignedOffsetKeepsActualExtremaAndDoesNotSplitCollisions()
    {
        // Width 513 gives the first bucket three possible hashes, followed by two per bucket.
        var window = new RangeLoadBins(100, 613);
        window.Observe(612, true, 0);
        window.Observe(102, true, 7);
        window.Observe(103, false, 6);
        window.Observe(102, true, 8);
        window.Observe(101, false, 40);
        var bins = window.Snapshot();
        _ = await Assert.That(bins.Length).IsEqualTo(3);
        _ = await Assert.That(bins[0]).IsEqualTo(new RangeLoadBin(101, 102, 1, 2, 55, 40));
        _ = await Assert.That(bins[1]).IsEqualTo(new RangeLoadBin(103, 103, 1, 0, 6, 6));
        _ = await Assert.That(bins[2]).IsEqualTo(new RangeLoadBin(612, 612, 0, 1, 0, 0));
        window.Observe(100, false, 1000);
        _ = await Assert.That(window.Snapshot()[0]).IsEqualTo(new RangeLoadBin(100, 102, 2, 2, 1055, 1000));
        _ = await Assert.That(bins[0].Hash).IsEqualTo(101UL);
    }

    [Test]
    public async Task AdjacentTopHashesRemainDistinctEvenInTheLastSingleHashRange()
    {
        var pair = new RangeLoadBins(ulong.MaxValue - 1, End);
        pair.Observe(ulong.MaxValue, true, 1);
        pair.Observe(ulong.MaxValue - 1, false, 1);
        var bins = pair.Snapshot();
        _ = await Assert.That(bins.Length).IsEqualTo(2);
        _ = await Assert.That(bins[0].Last).IsEqualTo(ulong.MaxValue - 1);
        var singleton = new RangeLoadBins(ulong.MaxValue, End);
        singleton.Observe(ulong.MaxValue, true, 1);
        _ = await Assert.That(singleton.Snapshot()[0]).IsEqualTo(bins[1]);
    }

    [Test]
    public async Task InvalidInputOrOverflowLeavesNoPartialCharge()
    {
        _ = await Assert.That(() => { _ = new RangeLoadBins(1, 1); }).Throws<ArgumentOutOfRangeException>();
        _ = await Assert.That(() => { _ = new RangeLoadBins(0, End + 1); }).Throws<ArgumentOutOfRangeException>();
        var window = new RangeLoadBins(1, 3);
        _ = await Assert.That(() => window.Observe(0, false, 0)).Throws<ArgumentOutOfRangeException>();
        _ = await Assert.That(() => window.Observe(3, false, 0)).Throws<ArgumentOutOfRangeException>();
        _ = await Assert.That(() => window.Observe(1, false, -1)).Throws<ArgumentOutOfRangeException>();
        _ = await Assert.That(window.Snapshot().Length).IsEqualTo(0);
        window.Observe(1, false, long.MaxValue);
        _ = await Assert.That(() => window.Observe(1, true, 1)).Throws<OverflowException>();
        _ = await Assert.That(window.Snapshot()[0]).IsEqualTo(new RangeLoadBin(1, 1, 1, 0, long.MaxValue, long.MaxValue));
    }
}
