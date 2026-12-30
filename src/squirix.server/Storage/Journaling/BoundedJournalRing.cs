using System;
using System.Diagnostics.CodeAnalysis;
using System.Numerics;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Threading;

namespace Squirix.Server.Storage.Journaling;

/// <summary>Bounded ring queue for journal work items (multi-producer, single consumer).</summary>
internal sealed class BoundedJournalRing : IDisposable
{
    /// <summary>Upper bound for one semaphore wait slice: a dead pipeline fails parked producers within this delay.</summary>
    private static readonly TimeSpan FailurePollInterval = TimeSpan.FromMilliseconds(5);

    private readonly SemaphoreSlim _availableSlots;
    private readonly HighResolutionDeadlineWait _deadlineWait;
    private readonly int _mask;
    private readonly SemaphoreSlim _reservations;
    private readonly int[] _published;
    private readonly JournalWorkItem?[] _slots;
    private readonly AutoResetEvent _workSignal = new(false);
    private int _consumerWaiting;
    private int _disposed;
    private long _head;
    private long _tail;

    internal BoundedJournalRing(int capacity, bool useHighResolutionTimer = true)
    {
        if (capacity <= 0 || !BitOperations.IsPow2(capacity))
            throw new ArgumentOutOfRangeException(nameof(capacity), "capacity must be a power of two.");

        _slots = new JournalWorkItem?[capacity];
        _published = new int[capacity];
        _mask = capacity - 1;
        _availableSlots = new SemaphoreSlim(capacity, capacity);
        _reservations = new SemaphoreSlim(capacity - 1, capacity);
        _deadlineWait = new HighResolutionDeadlineWait(_workSignal, useHighResolutionTimer);
    }

    internal bool IsDisposed => Volatile.Read(ref _disposed) != 0;

    /// <summary>Gets a value indicating whether deadline waits run without the high-resolution timer. Written and read by the journal thread.</summary>
    internal bool IsHighResolutionTimerUnavailable => _deadlineWait.IsHighResolutionUnavailable;

    public void Dispose()
    {
        Volatile.Write(ref _disposed, 1);
        _workSignal.Dispose();

        // Called only after the journal thread is joined (or never started), the one thread that touches the timer.
        _deadlineWait.Dispose();
        _availableSlots.Dispose();
        _reservations.Dispose();
    }

    internal async ValueTask EnqueueAsync(JournalWorkItem item, CancellationToken cancellationToken, Action? throwIfFailed = null)
    {
        // Slice the semaphore wait so a pipeline failure bounds producers parked on a full ring:
        // WaitAsync with a timeout still returns the moment a slot frees, so slicing only costs a
        // timer on contended waits and never delays the fast path. Without slices a dead journal
        // thread would leave producers parked here forever: the failure drain faults acks and
        // quarantines buffers but must not touch slot accounting while any thread may be alive.
        while (!await _availableSlots.WaitAsync(FailurePollInterval, cancellationToken).ConfigureAwait(false))
            throwIfFailed?.Invoke();

        PublishReserved(item, throwIfFailed);
    }

    internal void EndReservation(bool published)
    {
        if (!published)
            _ = _availableSlots.Release();
        _ = _reservations.Release();
    }

    internal void PublishReserved(JournalWorkItem item, Action? throwIfFailed)
    {
        try
        {
            // Inside the try: the slot is already acquired here, so a throwing post-acquire
            // poll must still release it instead of leaking semaphore capacity.
            throwIfFailed?.Invoke();
            while (!TryEnqueueCore(in item))
            {
                throwIfFailed?.Invoke();
                Thread.SpinWait(32);
            }

            // Fence publication before testing the registration. Leave it set until the consumer resumes,
            // so a preempted notifier cannot make later producers skip the wakeup of a parked consumer.
            if (Interlocked.CompareExchange(ref _consumerWaiting, 0, 0) != 0)
                NotifyWorkAvailable();
        }
        catch
        {
            _ = _availableSlots.Release();
            throw;
        }
    }

    internal async ValueTask ReserveAsync(Action check, CancellationToken token)
    {
        // A reservation holds capacity only. Leave at least one slot for a checkpoint or a scalar
        // producer that already owns the mutation gate. The ring tail advances only at publication.
        if (_mask == 0)
            throw new InvalidOperationException("A data reservation requires a separate control slot.");
        while (!await _reservations.WaitAsync(FailurePollInterval, token).ConfigureAwait(false))
            check();
        try
        {
            while (!await _availableSlots.WaitAsync(FailurePollInterval, token).ConfigureAwait(false))
                check();
        }
        catch
        {
            _ = _reservations.Release();
            throw;
        }
    }

    internal void NotifyWorkAvailable()
    {
        if (Volatile.Read(ref _disposed) == 1)
            return;

        // Control notifications may publish a deadline or roll completion without adding a ring item.
        // Keep them latched even before the consumer registers its next wait.
        // Dispose can still win the race after the check above, and letting the exception escape
        // would wrongly release the slot of an item that is already published.
        _workSignal.SetIfNotDisposed();
    }

    internal bool TryDequeue([NotNullWhen(true)] out JournalWorkItem? item)
    {
        if (!TryDequeueCore(out item))
            return false;

        _ = _availableSlots.Release();
        return true;
    }

    /// <summary>Waits for a control notification or deadline while the journal cannot drain the ring.</summary>
    /// <param name="timeoutMs">Milliseconds until the next deadline, or <see cref="Timeout.Infinite" />.</param>
    /// <remarks>Control notifications remain latched. Producers do not wake this wait because it leaves their wait registration unset.</remarks>
    internal void WaitForControl(int timeoutMs)
    {
        if (timeoutMs > 0 || timeoutMs == Timeout.Infinite)
            _deadlineWait.Wait(timeoutMs);
    }

    internal void WaitForWork(int timeoutMs, CancellationToken cancellationToken)
    {
        if (HasQueuedWork() || cancellationToken.IsCancellationRequested || timeoutMs == 0)
            return;

        if (timeoutMs < 0 && timeoutMs != Timeout.Infinite)
            return;

        // A fired signal means "re-evaluate": ring work, a group-commit deadline, or manifest roll
        // completion. Returning here lets the journal loop re-drain and recompute its next wait so a
        // group-commit notify (which adds no ring item) can never be lost. Only the journal thread waits.
        _ = Interlocked.Exchange(ref _consumerWaiting, 1);
        try
        {
            // An enqueue before registration may skip the event; recheck after the full fence before parking.
            if (!HasQueuedWork() && !cancellationToken.IsCancellationRequested)
                _deadlineWait.Wait(timeoutMs);
        }
        finally
        {
            Volatile.Write(ref _consumerWaiting, 0);
        }
    }

    private bool HasQueuedWork() => Volatile.Read(ref _tail) > Volatile.Read(ref _head);

    private bool TryDequeueCore([NotNullWhen(true)] out JournalWorkItem? item)
    {
        var head = Volatile.Read(ref _head);
        var tail = Volatile.Read(ref _tail);
        if (head >= tail)
        {
            item = null;
            return false;
        }

        var index = Convert.ToInt32(head & _mask);
        if (Volatile.Read(ref _published[index]) == 0)
        {
            item = null;
            return false;
        }

        item = _slots[index]!;
        _slots[index] = null;
        Volatile.Write(ref _published[index], 0);
        Volatile.Write(ref _head, head + 1);
        return true;
    }

    private bool TryEnqueueCore(ref readonly JournalWorkItem item)
    {
        while (true)
        {
            var tail = Interlocked.Read(ref _tail);
            var head = Volatile.Read(ref _head);
            if (tail - head >= _slots.Length)
                return false;

            if (Interlocked.CompareExchange(ref _tail, tail + 1, tail) != tail)
                continue;

            var index = Convert.ToInt32(tail & _mask);
            _slots[index] = item;
            Volatile.Write(ref _published[index], 1);
            return true;
        }
    }
}
