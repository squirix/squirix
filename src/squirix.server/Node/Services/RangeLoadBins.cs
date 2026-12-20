using System;

namespace Squirix.Server.Node.Services;

/// <summary>Inclusive observed bounds and unweighted client demand. PeakBytes is the largest individual sample.</summary>
internal readonly record struct RangeLoadBin(ulong Hash, ulong Last, long Reads, long Writes, long Bytes, long PeakBytes);

/// <summary>One externally synchronized range window. Keep separate weights until the limiting resource is known.</summary>
internal sealed class RangeLoadBins
{
    private const int MaximumBins = 256;
    private readonly ulong _start;
    private readonly UInt128 _width;
    private readonly RangeLoadBin[] _bins;
    private int _occupied;

    internal RangeLoadBins(ulong start, UInt128 end)
    {
        if (end <= start || end > ((UInt128)1 << 64))
            throw new ArgumentOutOfRangeException(nameof(end));

        _start = start;
        _width = end - start;
        _bins = new RangeLoadBin[_width < MaximumBins ? (int)_width : MaximumBins];
    }

    internal void Observe(ulong hash, bool write, long bytes)
    {
        if (hash < _start || hash - _start >= _width)
            throw new ArgumentOutOfRangeException(nameof(hash));
        ArgumentOutOfRangeException.ThrowIfNegative(bytes);

        // Both the full hash space and the scaled offset can exceed UInt64.
        int index = (int)(((UInt128)(hash - _start) * (uint)_bins.Length) / _width);
        ref var bin = ref _bins[index];
        if (bin.Reads == 0 && bin.Writes == 0)
        {
            bin = new(hash, hash, write ? 0 : 1, write ? 1 : 0, bytes, bytes);
            _occupied++;
            return;
        }

        bin = new(
            Math.Min(bin.Hash, hash),
            Math.Max(bin.Last, hash),
            checked(bin.Reads + (write ? 0 : 1)),
            checked(bin.Writes + (write ? 1 : 0)),
            checked(bin.Bytes + bytes),
            Math.Max(bin.PeakBytes, bytes));
    }

    internal RangeLoadBin[] Snapshot()
    {
        var result = new RangeLoadBin[_occupied];
        int index = 0;
        foreach (ref readonly var bin in _bins.AsSpan())
        {
            if (bin.Reads != 0 || bin.Writes != 0)
                result[index++] = bin;
        }

        return result;
    }
}
