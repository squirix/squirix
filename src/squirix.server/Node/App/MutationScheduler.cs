using System;
using System.Collections.Generic;
using System.Runtime.InteropServices;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Core;

namespace Squirix.Server.Node.App;

/// <summary>Orders canonical conflicts independently of the storage route. Each executor owns its taken request until it signals completion.</summary>
/// <typeparam name="T">The command retained through completion.</typeparam>
/// <typeparam name="TResult">The individual command result.</typeparam>
internal sealed class MutationScheduler<T, TResult>
{
    private readonly Lock _control = new();
    private readonly Func<CacheKey, int> _route;
    private readonly bool _serializeNamespace;
    private readonly Shard[] _shards;
    private TaskCompletionSource? _barrier;
    private Task? _stop;

    internal MutationScheduler(int shards, int calls, long bytes, Func<CacheKey, int> route, Action<IExecution> execute, TimeProvider clock, bool serializeNamespace = false)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(shards);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(calls);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(bytes);
        _route = route;
        _serializeNamespace = serializeNamespace;
        _shards = new Shard[shards];
        for (var i = 0; i < shards; i++)
            _shards[i] = new Shard(calls, bytes, execute, clock);
    }

    internal interface IExecution
    {
        T Command { get; }

        bool TryComplete(TResult result);

        bool TryFail(Exception error);
    }

    internal ValueTask<Ticket> SubmitAsync(CacheKey key, T command, int bytes, CancellationToken cancellationToken, Func<Exception>? onFull = null)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(bytes);
        var conflict = _serializeNamespace ? key with { Key = string.Empty } : key;
        return _shards[_route(conflict)].SubmitAsync(conflict, command, bytes, onFull, cancellationToken);
    }

    internal Counts Inspect(int shard) => _shards[shard].Inspect();

    internal async Task BarrierAsync(Func<ValueTask> action, CancellationToken cancellationToken)
    {
        Task drained;
        lock (_control)
        {
            ObjectDisposedException.ThrowIf(_stop != null, this);
            if (_barrier != null)
                throw new InvalidOperationException("A mutation barrier is already active.");
            _barrier = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            drained = CloseAdmissionAsync(false);
        }

        try
        {
            await drained.WaitAsync(cancellationToken).ConfigureAwait(false);
            await action().ConfigureAwait(false);
        }
        finally
        {
            lock (_control)
            {
                if (_stop == null)
                {
                    foreach (var shard in _shards)
                        shard.Open();
                }

                _barrier.SetResult();
                _barrier = null;
            }
        }
    }

    internal Task StopAsync()
    {
        lock (_control)
            return _stop ??= CloseAdmissionAsync(true);
    }

    private Task CloseAdmissionAsync(bool stop)
    {
        var pending = new Task[_shards.Length + 1];
        for (var i = 0; i < _shards.Length; i++)
            pending[i] = _shards[i].CloseAsync(stop);
        pending[^1] = stop && _barrier != null ? _barrier.Task : Task.CompletedTask;
        return Task.WhenAll(pending);
    }

    internal readonly record struct Ticket(Task<TResult> Completion);

    [StructLayout(LayoutKind.Auto)]
    internal readonly record struct Counts(int Calls, long Bytes, int Keys, int Waiting, long WaitingBytes);

    private sealed class Work : TaskCompletionSource<TResult>, IExecution
    {
        private readonly Shard _owner;

        internal Work(Shard owner, CacheKey conflict, T command, int bytes, CancellationToken token)
            : base(TaskCreationOptions.RunContinuationsAsynchronously)
        {
            _owner = owner;
            Conflict = conflict;
            Command = command;
            Bytes = bytes;
            Token = token;
            Node = new LinkedListNode<Work>(this);
        }

        public T Command { get; }

        internal TaskCompletionSource<Ticket>? Admission { get; set; }

        internal int Bytes { get; }

        internal CacheKey Conflict { get; }

        internal LinkedListNode<Work> Node { get; }

        internal CancellationTokenRegistration Registration { get; set; }

        internal CancellationToken Token { get; }

        public bool TryComplete(TResult result) => _owner.Finish(this, result, null);

        public bool TryFail(Exception error) => _owner.Finish(this, default, error);

        internal void Cancel() => _owner.Cancel(this);
    }

    private sealed class Shard : IThreadPoolWorkItem
    {
        private const int TurnCalls = 32;
        private const int TurnBytes = 256 * 1024;
        private readonly TimeProvider _clock;
        private readonly Action<IExecution> _execute;
        private readonly Dictionary<CacheKey, Lane> _lanes = [];
        private readonly long _maxBytes;
        private readonly int _maxCalls;
        private readonly LinkedList<Lane> _ready = new();

        /// <summary>Protects links, credits and ownership transitions. Execution always runs outside this lock.</summary>
        private readonly Lock _sync = new();

        private readonly LinkedList<Work> _waiting = new();
        private long _bytes;
        private int _calls;
        private TaskCompletionSource? _drained;
        private bool _running;
        private Lane? _spare;
        private bool _stopped;
        private long _waitingBytes;

        internal Shard(int calls, long bytes, Action<IExecution> execute, TimeProvider clock)
        {
            _maxCalls = calls;
            _maxBytes = bytes;
            _execute = execute;
            _clock = clock;
        }

        public void Execute()
        {
            var start = _clock.GetTimestamp();
            long bytes = 0;
            for (var i = 0; i < TurnCalls; i++)
            {
                Work work;
                lock (_sync)
                {
                    if (_ready.First == null)
                    {
                        _running = false;
                        return;
                    }

                    var lane = _ready.First.Value;
                    _ready.RemoveFirst();
                    work = lane.Queue.First!.Value;
                    if (work.Token.IsCancellationRequested)
                    {
                        Cancel(work);
                        continue;
                    }

                    lane.Queue.RemoveFirst();
                    lane.Active = work;
                    _ = work.Registration.Unregister();
                }

                try
                {
                    _execute(work);
                }
                catch (Exception error)
                {
                    _ = work.TryFail(error);
                }

                bytes += work.Bytes;
                if (bytes >= TurnBytes || _clock.GetElapsedTime(start) >= TimeSpan.FromMilliseconds(1))
                    break;
            }

            lock (_sync)
            {
                _running = false;
                Schedule();
            }
        }

        internal ValueTask<Ticket> SubmitAsync(CacheKey conflict, T command, int bytes, Func<Exception>? onFull, CancellationToken token)
        {
            ArgumentOutOfRangeException.ThrowIfGreaterThan(bytes, _maxBytes);
            ValueTask<Ticket> ticket;
            lock (_sync)
            {
                ObjectDisposedException.ThrowIf(_stopped, this);
                if (token.IsCancellationRequested)
                    return ValueTask.FromCanceled<Ticket>(token);

                var wait = _waiting.Count != 0 || !Fits(bytes);
                if (wait && (_waiting.Count == _maxCalls || bytes > _maxBytes - _waitingBytes))
                    return ValueTask.FromException<Ticket>(onFull?.Invoke() ?? new InvalidOperationException("Mutation admission queue is full."));

                var work = new Work(this, conflict, command, bytes, token);
                if (wait)
                {
                    work.Admission = new TaskCompletionSource<Ticket>(TaskCreationOptions.RunContinuationsAsynchronously);
                    _waiting.AddLast(work.Node);
                    _waitingBytes += bytes;
                    ticket = new ValueTask<Ticket>(work.Admission.Task);
                }
                else
                {
                    Enqueue(work);
                    ticket = ValueTask.FromResult(new Ticket(work.Task));
                }

                if (token.CanBeCanceled)
                    work.Registration = token.UnsafeRegister(static state => (state as Work)!.Cancel(), work);
                if (_running || _ready.Count == 0)
                    return ticket;
                _running = true;
            }

            // Start an uncontended turn on the submitting thread, outside the admission lock.
            Execute();
            return ticket;
        }

        internal Counts Inspect()
        {
            lock (_sync)
                return new Counts(_calls, _bytes, _lanes.Count, _waiting.Count, _waitingBytes);
        }

        internal Task CloseAsync(bool stop)
        {
            lock (_sync)
            {
                _drained ??= new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                if (stop)
                {
                    _stopped = true;
                    while (_waiting.First is { } node)
                    {
                        RemoveWaiter(node.Value);
                        _ = node.Value.Registration.Unregister();
                        node.Value.Admission!.SetException(new ObjectDisposedException(nameof(MutationScheduler<T, TResult>)));
                    }
                }

                if (_calls == 0)
                    _ = _drained.TrySetResult();
                return _drained.Task.WaitAsync(CancellationToken.None);
            }
        }

        internal void Open()
        {
            lock (_sync)
            {
                _drained = null;
                Promote();
            }
        }

        internal void Cancel(Work work)
        {
            lock (_sync)
            {
                if (work.Node.List == null)
                    return;
                if (work.Node.List == _waiting)
                {
                    RemoveWaiter(work);
                    work.Admission!.SetCanceled(work.Token);
                    Promote();
                    return;
                }

                var lane = _lanes[work.Conflict];
                lane.Queue.Remove(work.Node);
                work.SetCanceled(work.Token);
                Release(lane, work);
            }
        }

        internal bool Finish(Work work, TResult? result, Exception? error)
        {
            lock (_sync)
            {
                // Work objects are never reused. Their identity fences late signals even after lane reclamation.
                if (!_lanes.TryGetValue(work.Conflict, out var lane) || lane.Active != work)
                    return false;
                lane.Active = null;
                if (error == null)
                    work.SetResult(result!);
                else
                    work.SetException(error);
                Release(lane, work);
                return true;
            }
        }

        private void Enqueue(Work work)
        {
            _calls++;
            _bytes += work.Bytes;
            if (!_lanes.TryGetValue(work.Conflict, out var lane))
            {
                lane = _spare ?? new Lane();
                _spare = null;
                _lanes.Add(work.Conflict, lane);
            }

            lane.Queue.AddLast(work.Node);
            if (lane.Active == null && lane.Ready.List == null)
                _ready.AddLast(lane.Ready);
        }

        private bool Fits(int bytes) => _drained == null && _calls < _maxCalls && bytes <= _maxBytes - _bytes;

        private void Promote()
        {
            while (_waiting.First is { } node && Fits(node.Value.Bytes))
            {
                var work = node.Value;
                RemoveWaiter(work);
                if (work.Token.IsCancellationRequested)
                {
                    _ = work.Registration.Unregister();
                    work.Admission!.SetCanceled(work.Token);
                    continue;
                }

                Enqueue(work);
                work.Admission!.SetResult(new Ticket(work.Task));
                work.Admission = null;
            }

            Schedule();
        }

        private void Release(Lane lane, Work work)
        {
            _calls--;
            _bytes -= work.Bytes;
            if (lane.Active == null)
            {
                if (lane.Queue.Count == 0)
                {
                    if (lane.Ready.List != null)
                        _ready.Remove(lane.Ready);
                    _ = _lanes.Remove(work.Conflict);
                    _spare ??= lane;
                }
                else if (lane.Ready.List == null)
                {
                    _ready.AddLast(lane.Ready);
                }
            }

            if (_calls == 0)
                _ = _drained?.TrySetResult();
            Promote();
        }

        private void RemoveWaiter(Work work)
        {
            _waiting.Remove(work.Node);
            _waitingBytes -= work.Bytes;
        }

        private void Schedule()
        {
            if (!_running && _ready.Count != 0)
            {
                _running = true;
                _ = ThreadPool.UnsafeQueueUserWorkItem(this, false);
            }
        }

        private sealed class Lane
        {
            internal Lane()
            {
                Ready = new LinkedListNode<Lane>(this);
            }

            internal Work? Active { get; set; }

            internal LinkedList<Work> Queue { get; } = new();

            internal LinkedListNode<Lane> Ready { get; }
        }
    }
}
