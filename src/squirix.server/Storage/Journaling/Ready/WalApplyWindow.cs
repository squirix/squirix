using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Threading;

namespace Squirix.Server.Storage.Journaling.Ready;

/// <summary>Tracks admitted work through apply. Credits bound the distance ahead of the first missing sequence.</summary>
internal sealed class WalApplyWindow
{
    private readonly ulong[] _completed;
    private readonly TaskCompletionSource<ulong>?[] _waiting;
    private readonly TaskCompletionSource _timeout = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private Func<Exception>? _drainFailure;
    private int _available;
    private ulong _through;
    private TaskCompletionSource? _changed;

    internal WalApplyWindow(int capacity, ulong recovered)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(capacity);
        _completed = new ulong[capacity];
        _waiting = new TaskCompletionSource<ulong>?[capacity];
        _available = capacity;
        _through = recovered;
    }

    internal int Available => Volatile.Read(ref _available);

    internal QuiescenceGate Gate { get; } = new();

    internal ulong Through => Volatile.Read(ref _through);

    internal void Abandon(int count)
    {
        Refund(count);
        Gate.Exit();
        Signal();
    }

    internal void Applied(ulong last, int count)
    {
        // Publish the first marker last. A concurrent closer cannot observe half of an atomic range.
        var first = last - Convert.ToUInt64(count) + 1;
        for (var current = last; current > first; current--)
            Volatile.Write(ref _completed[Index(current)], current);

        _ = Interlocked.Exchange(ref _completed[Index(first)], first);
        Advance();
        Gate.Exit();
        Signal();
    }

    internal async ValueTask<Pause> PauseAsync(CancellationToken token)
    {
        Gate.Close();
        try
        {
            var drain = Gate.WaitAsync(CancellationToken.None);
            if (!drain.IsCompletedSuccessfully)
            {
                var completed = await Task.WhenAny(drain.AsTask(), _timeout.Task).WaitAsync(token).ConfigureAwait(false);
                await completed.ConfigureAwait(false);
            }

            return Volatile.Read(ref _drainFailure) is { } failure
                ? throw new InvalidOperationException("WAL drain failed.", failure())
                : new Pause(this);
        }
        catch
        {
            Resume();
            throw;
        }
    }

    internal int ReleaseWaiters(Exception error) => ReleaseWaiters(() => error);

    internal int ReleaseWaiters(Func<Exception> failure)
    {
        if (Interlocked.CompareExchange(ref _drainFailure, failure, null) != null)
            return 0;

        _timeout.SetResult();
        var released = 0;
        for (var i = 0; i < _waiting.Length; i++)
        {
            if (Volatile.Read(ref _waiting[i])?.TrySetException(failure()) == true)
                released++;
        }

        return released;
    }

    internal int Track(TaskCompletionSource<ulong> completion, long timestamp)
    {
        // Every tracked block already holds at least one credit. Probing cannot run out of slots.
        var index = Convert.ToInt32((timestamp & long.MaxValue) % _waiting.Length);
        while (Interlocked.CompareExchange(ref _waiting[index], completion, null) != null)
            index = index + 1 == _waiting.Length ? 0 : index + 1;

        // A producer can finish encoding after the timeout sweep passed its slot.
        if (Volatile.Read(ref _drainFailure) is { } failure)
            _ = completion.TrySetException(failure());

        return index;
    }

    internal void Untrack(int slot) => Volatile.Write(ref _waiting[slot], null);

    internal void Refund(int count) => Interlocked.Add(ref _available, count);

    internal TaskCompletionSource Register()
    {
        var current = Volatile.Read(ref _changed);
        if (current != null)
            return current;

        var signal = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        return Interlocked.CompareExchange(ref _changed, signal, null) ?? signal;
    }

    internal void Signal() => Interlocked.Exchange(ref _changed, null)?.SetResult();

    internal bool TryReserve(int count)
    {
        ArgumentOutOfRangeException.ThrowIfGreaterThan(count, _completed.Length);
        if (!Gate.TryEnter())
            return false;

        var available = Available;
        while (available >= count)
        {
            var observed = Interlocked.CompareExchange(ref _available, available - count, available);
            if (observed == available)
                return true;

            available = observed;
        }

        Gate.Exit();
        return false;
    }

    private void Advance()
    {
        // Sequence tags distinguish reuse. A slot cannot be assigned again until its previous gap closes.
        var prior = Through;
        while (Volatile.Read(ref _completed[Index(prior + 1)]) == prior + 1)
        {
            var observed = Interlocked.CompareExchange(ref _through, prior + 1, prior);
            if (observed == prior)
            {
                Refund(1);
                prior++;
            }
            else
            {
                prior = observed;
            }
        }
    }

    private int Index(ulong sequence) => Convert.ToInt32(sequence % Convert.ToUInt64(_completed.Length));

    private void Resume()
    {
        Gate.Open();
        Signal();
    }

    internal sealed class Pause : IDisposable
    {
        private WalApplyWindow? _owner;

        internal Pause(WalApplyWindow owner)
        {
            _owner = owner;
        }

        public void Dispose() => Interlocked.Exchange(ref _owner, null)?.Resume();
    }
}
