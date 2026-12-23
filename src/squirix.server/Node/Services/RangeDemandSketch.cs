using System;
using System.Collections.Generic;
using System.Numerics;
using Squirix.Server.Cluster.Dynamic;

namespace Squirix.Server.Node.Services;

/// <summary>One externally synchronized client window. Neither the histogram nor the sketch stores key material.</summary>
internal sealed class RangeDemandSketch
{
    private const int Capacity = 64;
    private const int Bins = 256;

    /// <summary>
    /// The frozen placement policy already budgets 200 bp of noise. Do not silently add more
    /// uncertainty when reducing the sketch to the exact-weight input of RangeSplitPlanner.
    /// </summary>
    private const int NoiseFloorBasisPoints = 200;
    private readonly Dictionary<ulong, int> _positions = [with(Capacity)];
    private readonly RangeDemandKey[] _heap = new RangeDemandKey[Capacity];
    private readonly long[] _histogram = new long[Bins];

    internal long Count { get; private set; }

    internal long P99Ticks => Count == 0 ? 0 : Percentile(_histogram, Count);

    internal static bool TryMergeHistogram(Span<long> destination, ReadOnlySpan<long> source)
    {
        if (destination.Overlaps(source, out var offset) && offset != 0)
            return false;
        if (!TryTotal(destination, out var current) || !TryTotal(source, out var added) || added > long.MaxValue - current)
            return false;

        for (var i = 0; i < Bins; i++)
            destination[i] += source[i];
        return true;
    }

    internal static bool TryP99(ReadOnlySpan<long> histogram, out long ticks)
    {
        ticks = 0;
        if (!TryTotal(histogram, out var total) || total == 0)
            return false;
        ticks = Percentile(histogram, total);
        return true;
    }

    internal static bool TrySplitSamples(ReadOnlySpan<RangeDemandKey> keys, long completedRequests, out RangeSplitPlanner.Sample[] samples)
    {
        samples = [];
        if (keys.Length is < 4 or > Capacity || completedRequests < 100)
            return false;

        var remaining = completedRequests;
        long uncertainty = 0;
        Span<RangeSplitPlanner.Sample> sorted = stackalloc RangeSplitPlanner.Sample[keys.Length];
        for (var i = 0; i < keys.Length; i++)
        {
            var key = keys[i];
            if (key.Error < 0 || key.Error >= key.Count || key.Count > remaining || key.Count > completedRequests / 2)
                return false;
            remaining -= key.Count;
            uncertainty += key.Error;
            sorted[i] = new RangeSplitPlanner.Sample(key.Hash, key.Count - key.Error);
        }

        // Every untracked hash is bounded by the missing mass. Use only witnessed weights.
        if (remaining != 0 || (Int128)uncertainty * 10_000 > (Int128)completedRequests * NoiseFloorBasisPoints)
            return false;

        sorted.Sort(static (a, b) => a.Hash.CompareTo(b.Hash));
        for (var i = 1; i < sorted.Length; i++)
        {
            if (sorted[i].Hash == sorted[i - 1].Hash)
                return false;
        }

        samples = new RangeSplitPlanner.Sample[sorted.Length];
        sorted.CopyTo(samples);
        return true;
    }

    internal void Observe(ulong hash, long latencyTicks)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(latencyTicks);
        Count = checked(Count + 1);
        _histogram[Bin(latencyTicks)]++;

        if (_positions.TryGetValue(hash, out var index))
        {
            var key = _heap[index];
            Sink(index, key with { Count = key.Count + 1 });
        }
        else if (_positions.Count < Capacity)
        {
            index = _positions.Count;
            var key = new RangeDemandKey(hash, 1, 0);
            while (index != 0 && Less(in key, in _heap[(index - 1) / 2]))
            {
                Put(index, in _heap[(index - 1) / 2]);
                index = (index - 1) / 2;
            }

            Put(index, in key);
        }
        else
        {
            var minimum = _heap[0];
            _ = _positions.Remove(minimum.Hash);

            // The new hash could have contributed at most the evicted minimum before this observation.
            // Restore the dictionary size first so Sink traverses all occupied heap slots.
            _positions.Add(hash, 0);
            Sink(0, new RangeDemandKey(hash, minimum.Count + 1, minimum.Count));
        }
    }

    internal long[] Histogram() => _histogram[..];

    internal RangeDemandKey[] Keys()
    {
        var result = _heap[.._positions.Count];
        Array.Sort(result, static (a, b) => a.Hash.CompareTo(b.Hash));
        return result;
    }

    private static bool TryTotal(ReadOnlySpan<long> histogram, out long total)
    {
        total = 0;
        if (histogram.Length != Bins)
            return false;
        foreach (var count in histogram)
        {
            if (count < 0 || count > long.MaxValue - total)
                return false;
            total += count;
        }

        return true;
    }

    /// <summary>
    /// Exact ticks through 15, pairs through 31, then four equal-width bins per power of two.
    /// Always report the upper edge so a latency guard cannot miss a breach within a bin.
    /// </summary>
    /// <param name="ticks">The measured duration in ticks.</param>
    /// <returns>The histogram bin for this duration.</returns>
    private static int Bin(long ticks)
    {
        if (ticks < 32)
            return ticks < 16 ? int.CreateChecked(ticks) : 16 + int.CreateChecked((ticks - 16) >> 1);
        var exponent = BitOperations.Log2(ulong.CreateChecked(ticks));
        return 24 + ((exponent - 5) * 4) + int.CreateChecked((ticks >> (exponent - 2)) & 3);
    }

    private static long Percentile(ReadOnlySpan<long> histogram, long total)
    {
        var rank = total - (total / 100);
        for (var i = 0; i < histogram.Length; i++)
        {
            if (rank > histogram[i])
            {
                rank -= histogram[i];
                continue;
            }

            if (i < 24)
                return i < 16 ? i : 17 + ((i - 16) * 2);
            var shift = 3 + ((i - 24) / 4);
            return long.CreateTruncating(((5UL + uint.CreateChecked(i & 3)) << shift) - 1);
        }

        throw new InvalidOperationException("The histogram does not contain its declared sample count.");
    }

    private static bool Less(in RangeDemandKey a, in RangeDemandKey b) =>
        a.Count < b.Count || (a.Count == b.Count && a.Hash < b.Hash);

    private void Sink(int index, in RangeDemandKey key)
    {
        var count = _positions.Count;
        while ((2 * index) + 1 < count)
        {
            var child = (2 * index) + 1;
            if (child + 1 < count && Less(in _heap[child + 1], in _heap[child]))
                child++;
            if (!Less(in _heap[child], in key))
                break;
            Put(index, in _heap[child]);
            index = child;
        }

        Put(index, in key);
    }

    private void Put(int index, in RangeDemandKey key)
    {
        _heap[index] = key;
        _positions[key.Hash] = index;
    }
}
