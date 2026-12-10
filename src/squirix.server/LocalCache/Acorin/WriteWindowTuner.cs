using System;
using System.Diagnostics;

namespace Squirix.Server.LocalCache.Acorin;

/// <summary>Adapts the writeback window size to the observed drain throughput.</summary>
internal sealed class WriteWindowTuner
{
    internal const int MinBytes = 4 * 1024 * 1024;

    private const int MaxBytes = 8 * 1024 * 1024;

    private const long FastTarget = 32L * 1024 * 1024;

    private readonly long _fileCacheReserve;

    private long _fastBytes;

    internal WriteWindowTuner(long fileCacheReserve)
    {
        _fileCacheReserve = fileCacheReserve;
    }

    internal long Contractions { get; private set; }

    internal long Expansions { get; private set; }

    internal long LargeObservations { get; private set; }

    internal int Limit { get; private set; } = MinBytes;

    internal long SmallObservations { get; private set; }

    internal void RecordThroughput(long settledBytes, long elapsedTicks)
    {
        if (settledBytes <= 0)
            return;
        if (Limit == MinBytes)
            SmallObservations++;
        else
            LargeObservations++;

        var msPerMiB = Stopwatch.GetElapsedTime(0, elapsedTicks).TotalMilliseconds / (settledBytes / (1024d * 1024d));
        if (msPerMiB >= 2)
        {
            UseSmallWindow();
            return;
        }

        if (msPerMiB > 0.9)
        {
            _fastBytes = 0;
            return;
        }

        // The active and previous writeback windows share the file-cache reservation.
        if (Limit == MaxBytes || _fileCacheReserve < 2L * MaxBytes)
            return;
        _fastBytes += Math.Min(settledBytes, MaxBytes);
        if (_fastBytes < FastTarget)
            return;
        Limit = MaxBytes;
        Expansions++;
        _fastBytes = 0;
    }

    internal void UseSmallWindow()
    {
        if (Limit == MaxBytes)
            Contractions++;
        Limit = MinBytes;
        _fastBytes = 0;
    }
}
