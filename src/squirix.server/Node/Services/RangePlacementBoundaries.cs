using System;
using Squirix.Transport.Wire;

namespace Squirix.Server.Node.Services;

/// <summary>Propose cuts only between whole observed bins. Nothing here authorizes a geometry change.</summary>
internal static class RangePlacementBoundaries
{
    internal const int MaximumCuts = 3;

    internal static ReadOnlySpan<ulong> Select(scoped in RangeRoute route, RangeDemand row, bool bytes, Span<ulong> cuts)
    {
        if (route.Owner != row.Group || route.Id != row.Range || route.Start >= route.End || route.End > RangeBoundaryCodec.EndOfSpace ||
            row.Bins is not { Length: >= 2 and <= 256 } || row.Reads < 0 || row.Writes < 0 || row.Reads > long.MaxValue - row.Writes ||
            row.Completed < RangeSamplingPolicy.MinimumRequests || row.ClientBytes < 0)
            return [];

        var total = bytes ? row.ClientBytes : row.Completed;
        if (total == 0)
            return [];

        Span<RangeLoadBin> bins = stackalloc RangeLoadBin[row.Bins.Length];
        row.Bins.CopyTo(bins);
        bins.Sort(static (a, b) => a.Hash.CompareTo(b.Hash));
        var distinct = CountHashes(in route, row, bins, bytes, total);
        return distinct < 4 ? [] : SelectCuts(bins, distinct, bytes, total, cuts);
    }

    private static int CountHashes(in RangeRoute route, RangeDemand row, ReadOnlySpan<RangeLoadBin> bins, bool bytes, long total)
    {
        long reads = row.Reads, writes = row.Writes, remaining = row.ClientBytes;
        var distinct = 0;
        for (var i = 0; i < bins.Length; i++)
        {
            ref readonly var bin = ref bins[i];
            if (bin.Hash < route.Start || bin.Last >= route.End || bin.Hash > bin.Last || (i > 0 && bins[i - 1].Last >= bin.Hash) || bin.Reads < 0 || bin.Reads > reads ||
                bin.Writes < 0 || bin.Writes > writes || bin.Bytes < 0 || bin.Bytes > remaining || bin.PeakBytes < 0 || bin.PeakBytes > bin.Bytes)
                return 0;

            var observations = bin.Reads + bin.Writes;
            var witnesses = Witnesses(in bin);
            if (observations < witnesses || (Int128)bin.PeakBytes * observations < bin.Bytes)
                return 0;

            // A second observed hash proves at least one operation belongs elsewhere,
            // but provides no lower bound on its bytes. Never assume a uniform distribution.
            var maxCount = observations - (witnesses - 1);
            var upper = bytes ? Int128.Min(bin.Bytes, (Int128)maxCount * bin.PeakBytes) : maxCount;
            if (upper > total / 2)
                return 0;

            reads -= bin.Reads;
            writes -= bin.Writes;
            remaining -= bin.Bytes;
            distinct += witnesses;
        }

        return reads == 0 && writes == 0 && remaining == 0 ? distinct : 0;
    }

    private static ReadOnlySpan<ulong> Neighbors(scoped ReadOnlySpan<RangeLoadBin> bins, int first, int best, int last, Span<ulong> cuts)
    {
        // Legal cuts form a contiguous interval because both prefix sums are monotonic.
        if (best < 0)
            return [];
        var count = 0;
        cuts[count++] = bins[best].Hash;
        if (best != first)
            cuts[count++] = bins[best - 1].Hash;
        if (best != last)
            cuts[count++] = bins[best + 1].Hash;
        return cuts[..count];
    }

    private static ReadOnlySpan<ulong> SelectCuts(scoped ReadOnlySpan<RangeLoadBin> bins, int distinct, bool bytes, long total, Span<ulong> cuts)
    {
        long left = 0, bestWeight = long.MaxValue;
        var leftHashes = 0;
        int first = -1, best = -1, last = -1;
        for (var i = 1; i < bins.Length; i++)
        {
            ref readonly var prior = ref bins[i - 1];
            left += bytes ? prior.Bytes : prior.Reads + prior.Writes;
            leftHashes += Witnesses(in prior);
            if (leftHashes < 2 || distinct - leftHashes < 2 || left == 0 || left == total)
                continue;

            if (first < 0)
                first = i;
            last = i;
            var heavier = Math.Max(left, total - left);
            if (heavier < bestWeight)
            {
                bestWeight = heavier;
                best = i;
            }
        }

        return Neighbors(bins, first, best, last, cuts);
    }

    private static int Witnesses(in RangeLoadBin bin) => bin.Hash == bin.Last ? 1 : 2;
}
