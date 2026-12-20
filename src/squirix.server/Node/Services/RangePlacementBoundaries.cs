using System;
using Squirix.Transport.Wire;

namespace Squirix.Server.Node.Services;

/// <summary>Propose cuts only between whole observed bins. Nothing here authorizes a geometry change.</summary>
internal static class RangePlacementBoundaries
{
    internal static ulong[] Select(RangeRoute route, RangeDemand row, bool bytes)
    {
        if (route.Owner != row.Group || route.Id != row.Range || route.Start >= route.End ||
            route.End > RangeBoundaryCodec.EndOfSpace || row.Bins is not { Length: >= 2 and <= 256 } ||
            row.Reads < 0 || row.Writes < 0 || row.Reads > long.MaxValue - row.Writes ||
            row.Completed < RangeSamplingPolicy.MinimumRequests || row.ClientBytes < 0)
            return [];

        long total = bytes ? row.ClientBytes : row.Completed;
        if (total == 0)
            return [];

        Span<RangeLoadBin> bins = stackalloc RangeLoadBin[row.Bins.Length];
        row.Bins.CopyTo(bins);
        bins.Sort(static (a, b) => a.Hash.CompareTo(b.Hash));
        long reads = row.Reads, writes = row.Writes, remaining = row.ClientBytes;
        int distinct = 0;
        for (int i = 0; i < bins.Length; i++)
        {
            ref readonly var bin = ref bins[i];
            if (bin.Hash < route.Start || bin.Last >= route.End || bin.Hash > bin.Last ||
                (i > 0 && bins[i - 1].Last >= bin.Hash) ||
                bin.Reads < 0 || bin.Reads > reads || bin.Writes < 0 || bin.Writes > writes ||
                bin.Bytes < 0 || bin.Bytes > remaining || bin.PeakBytes < 0 || bin.PeakBytes > bin.Bytes)
                return [];

            long observations = bin.Reads + bin.Writes;
            int witnesses = bin.Hash == bin.Last ? 1 : 2;
            if (observations < witnesses || (Int128)bin.PeakBytes * observations < bin.Bytes)
                return [];

            // A second observed hash proves at least one operation belongs elsewhere,
            // but provides no lower bound on its bytes. Never assume a uniform distribution.
            long maxCount = observations - (witnesses - 1);
            Int128 upper = bytes ? Int128.Min(bin.Bytes, (Int128)maxCount * bin.PeakBytes) : maxCount;
            if (upper > total / 2)
                return [];

            reads -= bin.Reads;
            writes -= bin.Writes;
            remaining -= bin.Bytes;
            distinct += witnesses;
        }

        if (reads != 0 || writes != 0 || remaining != 0 || distinct < 4)
            return [];

        long left = 0, bestWeight = long.MaxValue;
        int leftHashes = 0;
        int first = -1, best = -1, last = -1;
        for (int i = 1; i < bins.Length; i++)
        {
            ref readonly var prior = ref bins[i - 1];
            left += bytes ? prior.Bytes : prior.Reads + prior.Writes;
            leftHashes += prior.Hash == prior.Last ? 1 : 2;
            if (leftHashes < 2 || distinct - leftHashes < 2 || left == 0 || left == total)
                continue;

            if (first < 0)
                first = i;
            last = i;
            long heavier = Math.Max(left, total - left);
            if (heavier < bestWeight)
            {
                bestWeight = heavier;
                best = i;
            }
        }

        // Legal cuts form a contiguous interval because both prefix sums are monotonic.
        if (best < 0)
            return [];
        ulong median = bins[best].Hash;
        if (best == first)
            return best == last ? [median] : [median, bins[best + 1].Hash];
        return best == last ? [median, bins[best - 1].Hash] : [median, bins[best - 1].Hash, bins[best + 1].Hash];
    }
}
