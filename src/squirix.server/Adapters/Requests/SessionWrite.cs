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

    internal void HandOff(CacheKey key)
    {
        Submitted.Publish(key);
        Dispose();
    }

    /// <summary>Retain only the prior queue identity, never the payload or the entire session history.</summary>
    internal sealed class Link : TaskCompletionSource
    {
        private CacheKey _key;
        private bool _queued;

        internal Link()
            : base(TaskCreationOptions.RunContinuationsAsynchronously)
        {
        }

        internal bool Orders(CacheKey key) => Volatile.Read(ref _queued) && _key == key;

        internal void Publish(CacheKey key)
        {
            _key = key;
            Volatile.Write(ref _queued, true);
        }
    }
}
