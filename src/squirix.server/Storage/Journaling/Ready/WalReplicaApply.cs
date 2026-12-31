using System;
using System.Threading;
using System.Threading.Tasks;

namespace Squirix.Server.Storage.Journaling.Ready;

/// <summary>Raft already committed this effect. Its local checkpoint still requires both apply and disk sync.</summary>
internal sealed class WalReplicaApply
{
    private readonly WalReadyQueue _queue;
    private int _remaining = 2;
    private int _started;
    private ulong _sequence;

    internal WalReplicaApply(WalReadyQueue queue)
    {
        _queue = queue;
    }

    internal async ValueTask<TResult> ApplyAsync<TState, TResult>(TState state, Func<TState, CancellationToken, ValueTask<TResult>> apply)
    {
        if (Interlocked.Exchange(ref _started, 1) != 0)
            throw new InvalidOperationException("Duplicate replica apply.");

        try
        {
            return _queue.Failure is { } failure
                ? throw new InvalidOperationException("Replica journal failed.", failure)
                : await apply(state, CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception error)
        {
            _queue.Latch(error);
            throw;
        }
        finally
        {
            Arrive();
        }
    }

    internal void Synced(ulong sequence)
    {
        _sequence = sequence;
        Arrive();
    }

    private void Arrive()
    {
        if (Interlocked.Decrement(ref _remaining) != 0)
            return;

        var window = _queue.ApplyWindow!;
        if (_sequence == 0 || _queue.Failure != null)
            window.Abandon(1);
        else
            window.Applied(_sequence, 1);
    }
}
