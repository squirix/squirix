using System;
using System.Diagnostics;
using System.Threading;

namespace Squirix.Server.Acorin.Cache;

/// <summary>Holds the bytes parked in the current writeback window and drains them before the window is reused.</summary>
internal sealed class WriteWindow
{
    private readonly object _gate = new();

    private int _active;

    private long _appended;

    private bool _closing;

    private long _directoryBytes;

    private long _waitTicks;

    private long _waits;

    internal WriteWindow(int limit, long directory)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 16384);
        ArgumentOutOfRangeException.ThrowIfNegative(directory);
        Limit = limit;
        _directoryBytes = directory;
    }

    internal int Limit { get; private set; }

    internal int Records { get; private set; }

    internal ref long WaitTicks => ref _waitTicks;

    internal ref long Waits => ref _waits;

    internal bool BeginWrite(long bytes, Action flush)
    {
        lock (_gate)
        {
            while (_closing)
                _ = Monitor.Wait(_gate);
            var next = _appended + bytes + Math.Min(_directoryBytes, 4096L * (Records + 1)) + 8192;
            if (next > Limit)
            {
                _closing = true;
                try
                {
                    while (_active != 0)
                        _ = Monitor.Wait(_gate);

                    if (Records != 0)
                        Drain(flush, static action => action());
                    _appended = 0;
                    Records = 0;
                }
                catch
                {
                    _closing = false;
                    Monitor.PulseAll(_gate);
                    throw;
                }

                if (bytes + 12288 > Limit)
                {
                    _active = 1;
                    Records = 1;
                    return true;
                }

                _closing = false;
                Monitor.PulseAll(_gate);
            }

            _appended += bytes;
            Records++;
            _active++;
            return false;
        }
    }

    internal void Drain<T>(T state, Action<T> flush)
    {
        var t = Stopwatch.GetTimestamp();
        flush(state);
        _ = Interlocked.Increment(ref Waits);
        _ = Interlocked.Add(ref WaitTicks, Stopwatch.GetTimestamp() - t);
    }

    internal void EndWrite(bool exclusive)
    {
        lock (_gate)
        {
            _active--;
            if (exclusive)
            {
                _closing = false;
                _appended = Limit;
            }

            if (_active == 0 || exclusive)
                Monitor.PulseAll(_gate);
        }
    }

    internal void Resize(int limit)
    {
        if (!Monitor.IsEntered(_gate) || !_closing || _active != 0)
            throw new InvalidOperationException("Resize requires a quiescent window");
        Limit = limit;
    }

    internal void UseDiskDirectory(long directoryBytes)
    {
        lock (_gate)
            _directoryBytes = directoryBytes;
    }
}
