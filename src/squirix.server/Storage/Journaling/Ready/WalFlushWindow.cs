using System;

namespace Squirix.Server.Storage.Journaling.Ready;

/// <summary>One writer's bounded collection policy. Zero delay drains only immediately available work.</summary>
internal sealed class WalFlushWindow
{
    private readonly bool _adaptive;
    private readonly TimeSpan _maximum;

    internal WalFlushWindow(int maxRecords, int maxBytes, TimeSpan maximum = default, bool adaptive = false)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxBytes);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxRecords);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(maxRecords, PersistenceOptions.MaxGroupCommitBatch);
        ArgumentOutOfRangeException.ThrowIfLessThan(maximum, TimeSpan.Zero);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(maximum, TimeSpan.FromMilliseconds(int.MaxValue));
        MaxBytes = maxBytes;
        MaxRecords = maxRecords;
        _maximum = maximum;
        _adaptive = adaptive;
        Delay = adaptive ? maximum / 2 : maximum;
    }

    internal TimeSpan Delay { get; private set; }

    internal int MaxBytes { get; }

    internal int MaxRecords { get; }

    internal void Observe(int records)
    {
        if (!_adaptive)
            return;

        // Back off on isolated writes. Grow only when concurrent arrivals can share a sync.
        var ticks = records == 1 ? Delay.Ticks / 2 : Math.Min(_maximum.Ticks, Math.Max(1, Delay.Ticks * 2));
        Delay = TimeSpan.FromTicks(ticks);
    }
}
