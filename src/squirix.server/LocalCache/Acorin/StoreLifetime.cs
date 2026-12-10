using System;
using System.Threading;

namespace Squirix.Server.LocalCache.Acorin;

internal sealed class StoreLifetime : IDisposable
{
    private const int Closed = int.MinValue;

    private readonly ReaderWriterLockSlim _gate = new();

    private int _users;

    internal Lock CompactionGate { get; } = new();

    internal int WaitingWriteCount => _gate.WaitingWriteCount;

    public void Dispose()
    {
        if (Interlocked.Or(ref _users, Closed) == 0)
            _gate.Dispose();
    }

    internal void EnterReadLock() => ObjectDisposedException.ThrowIf(!TryEnter(false), this);

    internal void ExitReadLock()
    {
        _gate.ExitReadLock();
        Leave();
    }

    internal void ExitWriteLock()
    {
        _gate.ExitWriteLock();
        Leave();
    }

    internal bool TryEnterWriteLock(int millisecondsTimeout = Timeout.Infinite) => TryEnter(true, millisecondsTimeout);

    private void Leave()
    {
        // Count entrants from before the lock wait until after release.
        if (Interlocked.Decrement(ref _users) == Closed)
            _gate.Dispose();
    }

    private bool TryEnter(bool write, int millisecondsTimeout = Timeout.Infinite)
    {
        var observed = Volatile.Read(ref _users);
        while (observed >= 0)
        {
            var prior = Interlocked.CompareExchange(ref _users, observed + 1, observed);
            if (prior == observed)
            {
                try
                {
                    if (!write)
                    {
                        _gate.EnterReadLock();
                        return true;
                    }

                    if (_gate.TryEnterWriteLock(millisecondsTimeout))
                        return true;
                }
                catch
                {
                    Leave();
                    throw;
                }

                Leave();
                return false;
            }

            observed = prior;
        }

        return false;
    }
}
