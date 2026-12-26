using System;
using System.Threading.Tasks;
using Squirix.Server.Node.Services;
using Squirix.Server.TestKit;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>AR38. Only bounded, reproducible estimates may reach the placement planner.</summary>
public sealed class RangeDemandSketchTests
{
    /// <summary>Checks that every histogram bucket includes its upper edge.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task EveryHistogramBucketIncludesItsUpperEdge()
    {
        var sketch = new RangeDemandSketch();
        for (var bin = 0; bin < 256; bin++)
        {
            var upper = bin switch
            {
                < 16 => long.CreateChecked(bin),
                < 24 => 17L + ((bin - 16) * 2),
                _ => long.CreateChecked(((5UL + uint.CreateChecked(bin % 4)) << (3 + ((bin - 24) / 4))) - 1),
            };
            sketch.Observe(0, upper);
        }

        foreach (var count in sketch.Histogram())
            _ = await Assert.That(count).IsEqualTo(1L);
    }

    /// <summary>Checks that hot hashes survive churn and replay has stable bounds.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task HotHashesSurviveChurnAndReplay()
    {
        var sketch = Replay();
        var keys = sketch.Keys();
        _ = await Assert.That(keys.Length).IsEqualTo(64);
        _ = await Assert.That(sketch.Count).IsEqualTo(8100L);
        _ = await Assert.That(keys.AsSpan().SequenceEqual(Replay().Keys())).IsTrue();
        _ = await Assert.That(keys[0].Hash).IsEqualTo(0UL);
        _ = await Assert.That(keys[^1].Hash).IsEqualTo(ulong.MaxValue);

        long total = 0;
        foreach (var key in keys)
        {
            long actual = key.Hash is 0 or ulong.MaxValue ? 4000 : 1;
            _ = await Assert.That(key.Count - key.Error <= actual && actual <= key.Count).IsTrue();
            total += key.Count;
        }

        _ = await Assert.That(total).IsEqualTo(sketch.Count);
        _ = await Assert.That(RangeDemandSketch.TrySplitSamples(keys, total, out var first)).IsTrue();
        _ = await Assert.That(first[0].Weight).IsEqualTo(4000L);
        _ = await Assert.That(first[^1].Weight).IsEqualTo(4000L);
        Array.Reverse(keys);
        _ = await Assert.That(RangeDemandSketch.TrySplitSamples(keys, total, out var second)).IsTrue();
        _ = await Assert.That(first.AsSpan().SequenceEqual(second)).IsTrue();
        return;

        static RangeDemandSketch Replay()
        {
            var window = new RangeDemandSketch();
            for (ulong i = 1; i <= 100; i++)
            {
                window.Observe(i, 3);
                for (var j = 0; j < 40; j++)
                {
                    window.Observe(0, 7);
                    window.Observe(ulong.MaxValue, 13);
                }
            }

            return window;
        }
    }

    /// <summary>Checks that recompute nearest rank from merged counts without averaging percentiles.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task MergedCountsDetermineNearestRank()
    {
        var bulk = new RangeDemandSketch();
        var tail = new RangeDemandSketch();
        for (var i = 0; i < 99; i++)
            bulk.Observe(0, 5);
        tail.Observe(1, long.MaxValue);

        var histogram = bulk.Histogram();
        _ = await Assert.That(histogram.Length).IsEqualTo(256);
        _ = await Assert.That(RangeDemandSketch.TryMergeHistogram(histogram, tail.Histogram())).IsTrue();
        _ = await Assert.That(RangeDemandSketch.TryP99(histogram, out var ticks)).IsTrue();
        _ = await Assert.That(ticks).IsEqualTo(5L);
        _ = await Assert.That(RangeDemandSketch.TryMergeHistogram(histogram, tail.Histogram())).IsTrue();
        _ = await Assert.That(RangeDemandSketch.TryP99(histogram, out ticks)).IsTrue();
        _ = await Assert.That(ticks).IsEqualTo(long.MaxValue);
        _ = await Assert.That(bulk.P99Ticks).IsEqualTo(5L);
        _ = await Assert.That(tail.P99Ticks).IsEqualTo(long.MaxValue);
    }

    /// <summary>Checks that reject invalid or overflowing windows before changing counts.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task RejectBadWindowsBeforeCounting()
    {
        var sketch = new RangeDemandSketch();
        _ = NodeExceptionAssert.For<ArgumentOutOfRangeException>().Throws(sketch, static input => input.Observe(0, -1));
        _ = await Assert.That(sketch.Count).IsEqualTo(0L);
        var target = sketch.Histogram();
        _ = await Assert.That(RangeDemandSketch.TryP99(target, out _)).IsFalse();
        target[0] = long.MaxValue;
        var source = sketch.Histogram();
        source[1] = 1;
        _ = await Assert.That(RangeDemandSketch.TryMergeHistogram(target, source)).IsFalse();
        _ = await Assert.That(RangeDemandSketch.TryMergeHistogram(target, source.AsSpan(1))).IsFalse();
        source[^1] = -1;
        _ = await Assert.That(RangeDemandSketch.TryMergeHistogram(target, source)).IsFalse();
        _ = await Assert.That(target[0]).IsEqualTo(long.MaxValue);
        _ = await Assert.That(target[1]).IsEqualTo(0L);
        source[^1] = long.MaxValue;
        _ = await Assert.That(RangeDemandSketch.TryP99(source, out _)).IsFalse();
    }

    /// <summary>Checks that uncertain or incomplete demand cannot justify split.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task UncertainDemandCannotJustifySplit()
    {
        var window = new RangeDemandSketch();
        for (ulong i = 0; i < 1000; i++)
            window.Observe(i, 1);
        _ = await Assert.That(RangeDemandSketch.TrySplitSamples(window.Keys(), window.Count, out var samples)).IsFalse();
        _ = await Assert.That(samples.Length).IsEqualTo(0);

        RangeDemandKey[] keys = [new(0, 25, 2), new(1, 25, 0), new(2, 25, 0), new(3, 25, 0)];
        _ = await Assert.That(RangeDemandSketch.TrySplitSamples(keys, 100, out var reliable)).IsTrue();
        _ = await Assert.That(reliable[0].Weight).IsEqualTo(23L);
        _ = await Assert.That(RangeDemandSketch.TrySplitSamples(keys, 101, out _)).IsFalse();
        keys[0] = new RangeDemandKey(0, 25, 3);
        _ = await Assert.That(RangeDemandSketch.TrySplitSamples(keys, 100, out _)).IsFalse();
        keys[0] = new RangeDemandKey(1, 25, 0);
        _ = await Assert.That(RangeDemandSketch.TrySplitSamples(keys, 100, out _)).IsFalse();
        keys[0] = new RangeDemandKey(0, 76, 0);
        _ = await Assert.That(RangeDemandSketch.TrySplitSamples(keys, 151, out _)).IsFalse();
    }
}
