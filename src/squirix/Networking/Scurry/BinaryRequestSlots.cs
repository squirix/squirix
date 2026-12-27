using System.Collections.Generic;
using System.Numerics;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;

namespace Squirix.Networking.Scurry;

/// <summary>Reserves correlation IDs for a connection and admits overflow in arrival order.</summary>
internal sealed class BinaryRequestSlots
{
    internal const int Capacity = 128;
    private readonly Lock _gate = new();
    private readonly LinkedList<Waiter> _waiters = new();
    private volatile bool _closed;
    private ulong _high = ulong.MaxValue;
    private ulong _low = ulong.MaxValue;
    private volatile bool _queued;

    internal void Close()
    {
        lock (_gate)
        {
            _closed = true;
            while (_waiters.First is { } first)
            {
                _waiters.RemoveFirst();
                first.Value.Finish(-1);
            }

            SetQueued(false);
        }
    }

    internal void Release(int id)
    {
        _ = id < 64 ? Interlocked.Or(ref _low, 1UL << id) : Interlocked.Or(ref _high, 1UL << (id - 64));
        if (!_queued)
            return;
        lock (_gate)
            Drain();
    }

    internal bool TryTake(out int id)
    {
        id = -1;
        return !_closed && !_queued && TakeAvailable(out id);
    }

    internal ValueTask<int> WaitAsync(CancellationToken token)
    {
        lock (_gate)
        {
            if (_closed)
                return ValueTask.FromException<int>(new ChannelClosedException());
            if (token.IsCancellationRequested)
                return ValueTask.FromCanceled<int>(token);
            if (!_queued && TakeAvailable(out var id))
                return ValueTask.FromResult(id);
            var waiter = new Waiter(this, token);
            SetQueued(true);
            _waiters.AddLast(waiter.Node);
            waiter.Watch();
            Drain();
            return new ValueTask<int>(waiter.Task);
        }
    }

    private static bool Take(ref ulong bits, out int id)
    {
        var available = Volatile.Read(ref bits);
        while (available != 0)
        {
            var seen = Interlocked.CompareExchange(ref bits, available & (available - 1), available);
            if (seen == available)
            {
                id = BitOperations.TrailingZeroCount(available);
                return true;
            }

            available = seen;
        }

        id = -1;
        return false;
    }

    private void Cancel(Waiter waiter)
    {
        lock (_gate)
        {
            if (waiter.Node.List == null)
                return;
            _waiters.Remove(waiter.Node);
            SetQueued(_waiters.Count != 0);
            _ = waiter.TrySetCanceled(waiter.Token);
        }
    }

    private void Drain()
    {
        while (_waiters.First is { } first && TakeAvailable(out var id))
        {
            _waiters.RemoveFirst();
            first.Value.Finish(id);
        }

        SetQueued(_waiters.Count != 0);
    }

    private void SetQueued(bool queued) => _queued = queued;

    private bool TakeAvailable(out int id)
    {
        if (Take(ref _low, out id))
            return true;
        if (!Take(ref _high, out id))
            return false;
        id += 64;
        return true;
    }

    private sealed class Waiter : TaskCompletionSource<int>
    {
        private readonly BinaryRequestSlots _owner;
        private CancellationTokenRegistration _registration;

        internal Waiter(BinaryRequestSlots owner, CancellationToken token)
            : base(TaskCreationOptions.RunContinuationsAsynchronously)
        {
            _owner = owner;
            Token = token;
            Node = new LinkedListNode<Waiter>(this);
        }

        internal LinkedListNode<Waiter> Node { get; }

        internal CancellationToken Token { get; }

        internal void Finish(int id)
        {
            _ = _registration.Unregister();
            _ = id >= 0 ? TrySetResult(id) : TrySetException(new ChannelClosedException());
        }

        internal void Watch() => _registration = Token.UnsafeRegister(
            static state =>
            {
                if (state is Waiter waiter)
                    waiter._owner.Cancel(waiter);
            },
            this);
    }
}
