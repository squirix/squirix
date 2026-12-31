using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Threading.Attributes;

namespace Squirix.Server.Threading;

/// <summary>Runs blocking work on dedicated threads, serially in FIFO order when the limit is one.</summary>
/// <typeparam name="T">The type of queued work item.</typeparam>
internal sealed class DedicatedWorkerPool<T> : IDisposable
{
    private const int DefaultStopBudgetSeconds = 30;
    private const int IdleLifetimeMilliseconds = 30_000;

    /// <summary>Guards the queue and the completed flag; it is a monitor rather than a <see cref="Lock" /> because the idle consumer waits on it.</summary>
    private readonly object _gate = new();

    private readonly Action<T> _handler;
    private readonly int _maximumWorkers;
    private readonly Action<T, Exception> _onFault;
    private readonly Action? _onStopTimeout;
    private readonly Queue<QueuedItem> _queue = new();
    private readonly TimeSpan _stopBudget;
    private readonly List<Thread> _threads = [];
    private bool _abandoned;
    private int _busy;
    private bool _completed;

    /// <summary>Initializes a new instance of the <see cref="DedicatedWorkerPool{T}" /> class.</summary>
    /// <param name="handler">The handler invoked for each queued item.</param>
    /// <param name="onFault">
    /// Required callback invoked with the faulted item and its exception when a fire-and-forget item's handler throws, so the fault is surfaced rather than silently
    /// dropped. Completion-aware items surface faults only through their awaited <see cref="Task" />.
    /// </param>
    /// <param name="stopBudget">Total time to drain all workers, 30 seconds when <see langword="null" />.</param>
    /// <param name="onStopTimeout">Invoked when <see cref="Dispose" /> gives up waiting for active handlers.</param>
    /// <param name="maximumWorkers">Maximum concurrent handlers. Threads start on demand and retire when idle.</param>
    /// <exception cref="ArgumentOutOfRangeException">The budget is negative or the worker limit is not positive.</exception>
    internal DedicatedWorkerPool(Action<T> handler, Action<T, Exception> onFault, TimeSpan? stopBudget = null, Action? onStopTimeout = null, int maximumWorkers = 1)
    {
        ArgumentNullException.ThrowIfNull(handler);
        ArgumentNullException.ThrowIfNull(onFault);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maximumWorkers);
        _maximumWorkers = maximumWorkers;
        _handler = handler;
        _onFault = onFault;
        if (stopBudget < TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(stopBudget), stopBudget, "The stop budget must not be negative.");

        _stopBudget = stopBudget ?? TimeSpan.FromSeconds(DefaultStopBudgetSeconds);
        _onStopTimeout = onStopTimeout;
    }

    /// <summary>Gets the number of dedicated threads currently assigned to the pool, including idle workers.</summary>
    internal int WorkerCount
    {
        get
        {
            lock (_gate)
                return _threads.Count;
        }
    }

    /// <summary>Stops the pool within its budget and reports a timeout through the stop-timeout callback.</summary>
    public void Dispose()
    {
        if (TryStop(_stopBudget) || _onStopTimeout == null)
            return;

        // Disposal never throws; the callback is the reporting channel, and a failure of the channel
        // itself has nowhere to go without global state, so it is discarded by design.
        _ = Isolated.Run(_onStopTimeout, static callback => callback());
    }

    /// <summary>Enqueues an item and returns a <see cref="Task" /> that completes when the handler has run (or faulted) on the dedicated worker thread.</summary>
    /// <param name="item">The item to process on the dedicated worker thread.</param>
    /// <returns>
    /// A <see cref="Task" /> that completes with the handler's result, or faults with the handler's exception or <see cref="ObjectDisposedException" /> if the worker is
    /// disposed.
    /// </returns>
    internal Task EnqueueAsync(T item)
    {
        var completion = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        if (!TryEnqueue(new QueuedItem(completion, item)))
            _ = completion.TrySetException(new ObjectDisposedException(typeof(DedicatedWorkerPool<T>).FullName));

        return completion.Task;
    }

    /// <summary>Enqueues an item for fire-and-forget processing; returns immediately without waiting for the handler to run.</summary>
    /// <param name="item">The item to process on the dedicated worker thread.</param>
    /// <remarks>
    /// When the worker is disposed and the item cannot be enqueued, the failure is surfaced
    /// through <c language="csharp">onFault</c> rather than thrown to the caller.
    /// </remarks>
    internal void Post(T item)
    {
        if (!TryPost(item))
            InvokeOnFault(item, new ObjectDisposedException(typeof(DedicatedWorkerPool<T>).FullName));
    }

    /// <summary>Tries to schedule an item whose owner handles synchronous rejection.</summary>
    /// <param name="item">The work to dispatch.</param>
    /// <returns>False if the pool is already stopping.</returns>
    internal bool TryPost(T item) => TryEnqueue(new QueuedItem(null, item));

    /// <summary>Closes admission and drains accepted work. A handler cannot wait for itself.</summary>
    /// <param name="budget">Maximum time to wait for all consumers.</param>
    /// <returns>False on timeout. Running handlers finish and the workers refuse the remaining backlog.</returns>
    internal bool TryStop(TimeSpan budget)
    {
        lock (_gate)
        {
            if (_completed)
                return true;

            _completed = true;
            Monitor.PulseAll(_gate);
            if (_threads.Count == 0 || _threads.Contains(Thread.CurrentThread))
                return true;

            // Admission is closed. Only the last exiting worker signals this waiter.
            _ = Monitor.Wait(_gate, budget);
            _abandoned = _threads.Count != 0;
            return !_abandoned;
        }
    }

    private void InvokeOnFault(T item, Exception ex) =>

        // The onFault callback is the last reporting channel for a fire-and-forget fault. If it throws,
        // the fault has nowhere else to go without global state, so both failures are discarded by design
        // and the worker continues instead of crashing.
        _ = Isolated.Run((OnFault: _onFault, Item: item, Fault: ex), static state => state.OnFault(state.Item, state.Fault));

    private void Refuse(QueuedItem work)
    {
        var refusal = new ObjectDisposedException(typeof(DedicatedWorkerPool<T>).FullName);
        if (work.Completion == null)
            InvokeOnFault(work.Item, refusal);
        else
            _ = work.Completion.TrySetException(refusal);
    }

    private void Run()
    {
        while (TryTake(out var work, out var refuse))
        {
            if (refuse)
                Refuse(work);
            else if (work.Completion == null)
                RunHandler(work.Item);
            else
                RunCompletion(work);

            lock (_gate)
                _busy--;
        }
    }

    private void RunCompletion(QueuedItem work) => work.Completion?.RunIsolated(work.Item, _handler);

    private void RunHandler(T item)
    {
        // Worker isolation: one bad item must not kill the consumer thread.
        var failure = Isolated.Run((Handler: _handler, Item: item), static state => state.Handler(state.Item));
        if (failure != null)
            InvokeOnFault(item, failure);
    }

    private void StartWorker()
    {
        var thread = new Thread(Run) { IsBackground = true, Name = $"DedicatedWorkerPool<{typeof(T).Name}>" };
        _threads.Add(thread);
        try
        {
            thread.UnsafeStart();
        }
        catch
        {
            _ = _threads.Remove(thread);
            throw;
        }
    }

    private bool TryEnqueue(QueuedItem work)
    {
        lock (_gate)
        {
            if (_completed)
                return false;

            // Start before accepting the item so a failure cannot leave an unacknowledged write queued.
            if (_threads.Count < _maximumWorkers && _busy + _queue.Count >= _threads.Count)
                StartWorker();

            _queue.Enqueue(work);
            Monitor.Pulse(_gate);
            return true;
        }
    }

    private bool TryTake(out QueuedItem work, out bool refuse)
    {
        lock (_gate)
        {
            var expired = false;
            while (!_queue.TryDequeue(out work))
            {
                if (_completed || expired)
                {
                    // Retire under the admission lock so a concurrent enqueue never counts an exiting worker.
                    _ = _threads.Remove(Thread.CurrentThread);
                    if (_completed && _threads.Count == 0)
                        Monitor.PulseAll(_gate);

                    refuse = false;
                    return false;
                }

                expired = !Monitor.Wait(_gate, IdleLifetimeMilliseconds);
            }

            refuse = _abandoned;
            _busy++;
            return true;
        }
    }

    [Immutable]
    private readonly record struct QueuedItem
    {
        internal QueuedItem(TaskCompletionSource? completion, T item)
        {
            Completion = completion;
            Item = item;
        }

        internal TaskCompletionSource? Completion { get; }

        internal T Item { get; }
    }
}
