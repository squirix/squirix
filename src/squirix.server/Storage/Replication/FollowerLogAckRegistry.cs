using System;
using System.Collections.Generic;
using System.Runtime.ExceptionServices;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Threading;

namespace Squirix.Server.Storage.Replication;

/// <summary>Tracks the acknowledgments of follower-log durable operations whose work item was scheduled on a pool thread.</summary>
/// <remarks>
/// An acknowledgment is tracked right before its work item is scheduled and is untracked by the pool thread after it wrote the
/// outcome of the operation, or by the shutdown drain, which faults whatever is still in flight. There is no pending state: the
/// caller never removes a scheduled acknowledgment. Completion goes through <see cref="TaskCompletionSource.TrySetResult()" /> and
/// its siblings, so the first writer wins and a late outcome after the drain is a no-op.
/// </remarks>
[ThreadSafe]
internal sealed class FollowerLogAckRegistry : IDisposable
{
    private readonly bool _ownsWriters;
    private readonly Lock _sync = new();
    private readonly FollowerLogWriters _writers;
    private Exception? _failure;
    private List<TaskCompletionSource> _inFlight = [];

    /// <summary>Initializes a new instance of the <see cref="FollowerLogAckRegistry" /> class.</summary>
    /// <param name="writers">Shared node workers, or null for a standalone log.</param>
    internal FollowerLogAckRegistry(FollowerLogWriters? writers = null)
    {
        _ownsWriters = writers == null;
        _writers = writers ?? new FollowerLogWriters();
    }

    /// <summary>Gets a value indicating whether shutdown has taken ownership of pending acknowledgments.</summary>
    internal bool IsClosed => Volatile.Read(ref _failure) != null;

    /// <summary>Closes admission for this log without stopping other groups.</summary>
    public void Dispose() => _ = FaultAll(new ObjectDisposedException(nameof(FollowerLog)));

    /// <summary>Releases an acknowledgment once the pool thread wrote the outcome of its operation; a no-op after the drain.</summary>
    /// <param name="ack">Acknowledgment previously passed to <see cref="Track" />.</param>
    internal void Complete(TaskCompletionSource ack)
    {
        lock (_sync)
            _ = _inFlight.Remove(ack);
    }

    /// <summary>Faults every tracked acknowledgment with <paramref name="failure" /> and closes the registry.</summary>
    /// <param name="failure">Failure reported to the in-flight waiters and to every later <see cref="Track" /> call.</param>
    /// <returns>The number of waiters this call faulted; an acknowledgment whose outcome was already written is not counted.</returns>
    internal int FaultAll(Exception failure)
    {
        ArgumentNullException.ThrowIfNull(failure);
        List<TaskCompletionSource> taken;
        Exception recorded;
        lock (_sync)
        {
            if (_failure == null)
                Volatile.Write(ref _failure, failure);

            recorded = _failure;
            taken = _inFlight;
            _inFlight = [];
        }

        if (_ownsWriters)
            _writers.Dispose();

        return taken.FaultPending(recorded);
    }

    /// <summary>Admits the work and its acknowledgment together, before shutdown can take the waiters.</summary>
    /// <param name="ack">The completion owned by this operation.</param>
    /// <param name="work">Durable work to dispatch on this log.</param>
    internal void Schedule(TaskCompletionSource ack, FollowerLogDurable.TrackedDurableWorkBase work)
    {
        lock (_sync)
        {
            TrackCore(ack);
            try
            {
                _writers.Schedule(work);
            }
            catch
            {
                _ = _inFlight.Remove(ack);
                throw;
            }
        }
    }

    /// <summary>Tracks an acknowledgment before its work item is scheduled.</summary>
    /// <param name="ack">Acknowledgment completed by the pool thread or faulted by the drain.</param>
    /// <exception cref="ObjectDisposedException">The registry was drained; the recorded failure is rethrown so no waiter parks on an operation nobody releases.</exception>
    internal void Track(TaskCompletionSource ack)
    {
        ArgumentNullException.ThrowIfNull(ack);
        lock (_sync)
            TrackCore(ack);
    }

    private void TrackCore(TaskCompletionSource ack)
    {
        if (_failure != null)
            ExceptionDispatchInfo.Capture(_failure).Throw();

        _inFlight.Add(ack);
    }
}
