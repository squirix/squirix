using System;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Transport.Wire;

namespace Squirix.Server.Networking.Resp;

internal sealed class SessionDeadline : IDisposable
{
    private readonly Lock _gate = new();
    private readonly TimeProvider _clock;
    private readonly TimeSpan _timeout;
    private readonly CancellationToken _abort;
    private readonly ITimer _timer;
    private readonly CancellationTokenRegistration _registration;
    private Command? _active;
    private long _started;
    private bool _armed;
    private int _disposed;

    internal SessionDeadline(TimeProvider clock, TimeSpan timeout, CancellationToken abort)
    {
        _clock = clock;
        _timeout = timeout;
        _abort = abort;
        _timer = clock.CreateTimer(static s => Unsafe.As<SessionDeadline>(s)!.Tick(), this, Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
        _registration = abort.UnsafeRegister(static s => Unsafe.As<SessionDeadline>(s)!.Abort(), this);
    }

    public void Dispose()
    {
        lock (_gate)
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0)
                return;
            _active?.Dispose();
        }

        _registration.Dispose();
        _timer.Dispose();
    }

    internal static CancellationTokenSource Start(ref SessionDeadline? deadlines, CancellationToken connection, CancellationToken parent)
    {
        if (parent != connection)
            return new TimedCancellation(RpcAttemptTimeout.OperationDeadline, TimeProvider.System, parent);

        deadlines ??= new SessionDeadline(TimeProvider.System, RpcAttemptTimeout.OperationDeadline, connection);
        return deadlines.Begin();
    }

    internal CancellationTokenSource Begin()
    {
        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            _abort.ThrowIfCancellationRequested();
            if (_active != null)
                throw new InvalidOperationException("Overlapping RESP commands.");
            _started = _clock.GetTimestamp();
            _active = new Command(this);
            if (!_armed)
            {
                _armed = true;
                _ = _timer.Change(_timeout, Timeout.InfiniteTimeSpan);
            }

            return _active;
        }
    }

    private void Tick()
    {
        lock (_gate)
        {
            if (Volatile.Read(ref _disposed) != 0)
                return;
            if (_active != null)
            {
                var remaining = _timeout - _clock.GetElapsedTime(_started);
                if (remaining > TimeSpan.Zero)
                {
                    _ = _timer.Change(remaining < TimeSpan.FromMilliseconds(1) ? TimeSpan.FromMilliseconds(1) : remaining, Timeout.InfiniteTimeSpan);
                    return;
                }

                _active.Signal();
            }

            _armed = false;
        }
    }

    private void Abort()
    {
        lock (_gate)
            _active?.Signal();
    }

    private sealed class Command : CancellationTokenSource
    {
        private readonly SessionDeadline _owner;
        private bool _signaling;
        private bool _released;

        internal Command(SessionDeadline owner)
        {
            _owner = owner;
        }

        internal void Signal()
        {
            if (!_signaling && !IsCancellationRequested)
            {
                _signaling = true;
                _ = SignalAsync();
            }
        }

        protected override void Dispose(bool disposing)
        {
            lock (_owner._gate)
            {
                if (_released)
                    return;
                _released = true;
                if (ReferenceEquals(_owner._active, this))
                    _owner._active = null;
                if (!_signaling)
                    base.Dispose(disposing);
            }
        }

        private async Task SignalAsync()
        {
            try
            {
                await CancelAsync().ConfigureAwait(false);
            }
            catch (AggregateException error)
            {
                // A callback failure must not prevent releasing the command.
                _ = error.InnerExceptions;
            }
            finally
            {
                lock (_owner._gate)
                {
                    _signaling = false;
                    if (_released)
                        base.Dispose(true);
                }
            }
        }
    }
}
