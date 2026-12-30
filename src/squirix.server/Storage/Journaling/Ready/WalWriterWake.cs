using System;
using System.Threading;
using Squirix.Server.Threading;

namespace Squirix.Server.Storage.Journaling.Ready;

/// <summary>One writer owns the deadline timer. A producer may still hold a wake reference at shutdown.</summary>
internal sealed class WalWriterWake : IDisposable
{
    private readonly AutoResetEvent _work = new(false);
    private readonly HighResolutionDeadlineWait _deadline;
    private readonly Lock _lifetime = new();
    private int _disposed;

    internal WalWriterWake()
    {
        _deadline = new HighResolutionDeadlineWait(_work, true);
    }

    public void Dispose()
    {
        lock (_lifetime)
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0)
                return;

            _deadline.Dispose();
            _work.Dispose();
        }
    }

    internal void Signal()
    {
        lock (_lifetime)
        {
            if (Volatile.Read(ref _disposed) == 0)
                _ = _work.Set();
        }
    }

    internal void Wait(TimeSpan delay) => _deadline.Wait(
        delay == Timeout.InfiniteTimeSpan ? Timeout.Infinite : Convert.ToInt32(Math.Ceiling(delay.TotalMilliseconds)));
}
