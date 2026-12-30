using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Core;
using Squirix.Server.Node.App;

namespace Squirix.Server.Adapters.Requests;

/// <summary>A frame-order submission link and its exclusive scheduler turn.</summary>
internal sealed class SessionWrite : IDisposable
{
    private readonly int _bytes;
    private readonly TaskCompletionSource<MutationScheduler<SessionWrite, bool>.IExecution> _ready = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private MutationScheduler<SessionWrite, bool>.IExecution? _turn;

    internal SessionWrite(Task previous, int bytes, Link? adjacent = null)
    {
        Previous = previous;
        Adjacent = adjacent;
        _bytes = Math.Max(1, bytes);
    }

    internal NodeCacheEntry<StoredValue>? Entry { get; set; }

    internal bool OrderedByKey { get; private set; }

    internal (int Lane, Task Predecessor)? SessionOrder { get; private set; }

    internal CacheKey? PlainSet { get; set; }

    internal Task Previous { get; }

    internal Link Submitted { get; } = new();

    private Link? Adjacent { get; }

    public void Dispose()
    {
        _ = _turn?.TryComplete(true);
        _turn = null;
    }

    internal static void Take(MutationScheduler<SessionWrite, bool>.IExecution work) => work.Command._ready.SetResult(work);

    internal async ValueTask AcquireAsync(MutationScheduler<SessionWrite, bool> scheduler, CacheKey key, CancellationToken token)
    {
        await Previous.WaitAsync(token).ConfigureAwait(false);
        var ticket = await scheduler.SubmitAsync(
            key,
            this,
            _bytes,
            token,
            static () => new ServerCallException(FrameStatus.ResourceExhausted, "Mutation admission queue is full.")).ConfigureAwait(false);

        // Every dependency now points to an earlier admission. Never abandon a turn won concurrently with cancellation.
        Submitted.SetResult();
        if (!_ready.Task.IsCompleted && await Task.WhenAny(_ready.Task, ticket.Completion).WaitAsync(CancellationToken.None).ConfigureAwait(false) == ticket.Completion)
            _ = await ticket.Completion.WaitAsync(CancellationToken.None).ConfigureAwait(false);
        _turn = await _ready.Task.WaitAsync(CancellationToken.None).ConfigureAwait(false);
        token.ThrowIfCancellationRequested();
        OrderedByKey = Adjacent?.Orders(key) == true;
    }

    internal async ValueTask WaitForPrefixAsync(Task predecessor, CacheKey key, CancellationToken token)
    {
        if (Adjacent != null)
        {
            var ready = Adjacent.WaitForLaneAsync();
            if (ready.IsCompletedSuccessfully || await Task.WhenAny(ready, predecessor).WaitAsync(token).ConfigureAwait(false) == ready)
            {
                var (priorKey, lane) = await ready.ConfigureAwait(false);
                if (priorKey != key && string.Equals(priorKey.Namespace, key.Namespace, StringComparison.Ordinal) && !predecessor.IsCompletedSuccessfully)
                {
                    // The preceding effect is already in this FIFO. Only admission may overlap its apply.
                    SessionOrder = (lane, predecessor);
                    return;
                }
            }
        }

        await predecessor.WaitAsync(token).ConfigureAwait(false);
    }

    internal void HandOff(CacheKey key)
    {
        Submitted.Publish(key, SessionOrder == null);
        Dispose();
    }

    /// <summary>Retain only the prior queue identity, never the payload or the entire session history.</summary>
    internal sealed class Link : TaskCompletionSource
    {
        private CacheKey _key;
        private int _lane = -1;
        private TaskCompletionSource<(CacheKey Key, int Lane)>? _waiter;
        private bool _queued;

        internal Link()
            : base(TaskCreationOptions.RunContinuationsAsynchronously)
        {
        }

        internal void JournalReady(CacheKey key, int lane)
        {
            _ = Interlocked.Exchange(ref _lane, lane);
            _ = Volatile.Read(ref _waiter)?.TrySetResult((key, lane));
        }

        internal Task<(CacheKey Key, int Lane)> WaitForLaneAsync()
        {
            // Only the immediately following frame can subscribe. Register before rechecking publication.
            var waiter = new TaskCompletionSource<(CacheKey Key, int Lane)>(TaskCreationOptions.RunContinuationsAsynchronously);
            _ = Interlocked.Exchange(ref _waiter, waiter);
            var lane = Volatile.Read(ref _lane);
            if (lane >= 0)
                _ = waiter.TrySetResult((_key, lane));
            return waiter.Task;
        }

        internal bool Orders(CacheKey key) => Volatile.Read(ref _queued) && _key == key;

        internal void Publish(CacheKey key, bool ordered)
        {
            _key = key;
            Volatile.Write(ref _queued, ordered);
        }
    }
}
