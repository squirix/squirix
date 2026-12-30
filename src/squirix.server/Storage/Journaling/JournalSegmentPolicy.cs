using System;
using Squirix.Server.Attributes;

namespace Squirix.Server.Storage.Journaling;

/// <summary>Defines WAL segment limits and the pressure thresholds used by retention.</summary>
[Immutable]
internal sealed class JournalSegmentPolicy
{
    private const int MinHighWaterSegmentCount = 2;

    private readonly long _largestFrameBytes;

    internal JournalSegmentPolicy(PersistenceOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        _largestFrameBytes = Convert.ToInt64(options.MinimumSegmentMb) * 1024L * 1024L;
        MaxSegmentBytes = ClampMb(options.EffectiveJournalMaxSegmentMb, JournalSegmentLimits.DefaultMaxSegmentMb, JournalSegmentLimits.HardMaxSegmentMb);
        MaxSegmentCount = Clamp(options.JournalMaxSegmentCount, JournalSegmentLimits.DefaultMaxSegmentCount, JournalSegmentLimits.HardMaxSegmentCount);
        MaxTotalBytes = ClampMb(options.JournalMaxTotalBytesMb, JournalSegmentLimits.DefaultMaxTotalBytesMb, JournalSegmentLimits.HardMaxTotalBytesMb);
        HighWaterBytes = MaxTotalBytes * JournalSegmentLimits.HighWaterPercent / 100L;
        HighWaterSegmentCount = Math.Max(MinHighWaterSegmentCount, Convert.ToInt32(Convert.ToInt64(MaxSegmentCount) * JournalSegmentLimits.HighWaterPercent / 100L));
    }

    internal long HighWaterBytes { get; }

    internal int HighWaterSegmentCount { get; }

    /// <summary>
    /// Gets a value indicating whether a full segment plus the largest journal frame stays below the high-water mark in bytes, and the high-water
    /// segment count stays below the segment count cap.
    /// </summary>
    /// <remarks>
    /// When it does not, a snapshot at the high-water mark may free no segment before the active one fills the quota, and a state transfer can wait for
    /// space that never comes.
    /// </remarks>
    internal bool LeavesHeadroomBelowHighWater => MaxSegmentBytes + _largestFrameBytes < HighWaterBytes && HighWaterSegmentCount < MaxSegmentCount;

    /// <summary>Gets the configured segment size in bytes.</summary>
    internal long MaxSegmentBytes { get; }

    /// <summary>Gets the configured journal segment count cap.</summary>
    internal int MaxSegmentCount { get; }

    internal long MaxTotalBytes { get; }

    internal static string EvaluatePressureState(long usedBytes, long highWaterBytes, long maxBytes) => (usedBytes >= maxBytes, usedBytes >= highWaterBytes) switch
    {
        (true, _) => "critical",
        (false, true) => "high",
        (false, false) => "normal",
    };

    /// <summary>Tells whether the journal holds at least the soft high-water share of its total byte cap or of its segment count cap.</summary>
    /// <param name="totalBytes">Current on-disk journal total bytes.</param>
    /// <param name="segmentCount">Current on-disk journal segment count.</param>
    /// <returns><see langword="true" /> when either the bytes or the segment count reached its high-water mark.</returns>
    internal bool IsAtHighWater(long totalBytes, int segmentCount) => totalBytes >= HighWaterBytes || segmentCount >= HighWaterSegmentCount;

    private static int Clamp(int value, int defaultValue, int hardMax) => value <= 0 ? defaultValue : Math.Min(value, hardMax);

    private static long ClampMb(int valueMb, int defaultMb, int hardMaxMb)
    {
        var mb = valueMb <= 0 ? defaultMb : Math.Min(valueMb, hardMaxMb);
        return Convert.ToInt64(mb) * 1024L * 1024L;
    }
}
