using System;

namespace Squirix.E2ETests.Cluster;

/// <summary>Global slots for a fixed offered rate, independent of request completion and worker assignment.</summary>
internal sealed class PlacementSchedule
{
    private const int WarmupSeconds = 30;
    private const int TotalSeconds = WarmupSeconds + 120;
    private const int KeyMask = 4095;

    private readonly int _requestsPerSecond;

    internal PlacementSchedule(int requestsPerSecond, int workers)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(requestsPerSecond);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(requestsPerSecond, int.MaxValue / TotalSeconds);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(workers);

        _requestsPerSecond = requestsPerSecond;
        Count = checked(requestsPerSecond * TotalSeconds);
        WarmupCount = checked(requestsPerSecond * WarmupSeconds);
        Workers = workers;
    }

    internal int Count { get; }

    internal int WarmupCount { get; }

    internal int Workers { get; }

    internal long DueTicks(int index, long frequency)
    {
        ValidateIndex(index);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(frequency);

        // Round each absolute deadline up independently so fractional periods never accumulate drift.
        var numerator = Int128.CreateChecked(index) * frequency;
        return long.CreateChecked((numerator + _requestsPerSecond - 1) / _requestsPerSecond);
    }

    internal bool IsWrite(int index)
    {
        ValidateIndex(index);
        return (index & 1) != 0;
    }

    internal int KeyIndex(int index)
    {
        ValidateIndex(index);

        // Odd multiplication permutes all 12-bit keys. Offset writes to avoid immediate read/write pairs.
        var pair = (index >> 1) & KeyMask;
        var offset = (index & 1) * 977;
        return ((pair * 2531) + offset) & KeyMask;
    }

    private void ValidateIndex(int index)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(index);
        ArgumentOutOfRangeException.ThrowIfGreaterThanOrEqual(index, Count);
    }
}
