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

    internal SessionWrite(Task previous, int bytes)
    {
        Previous = previous;
        _bytes = Math.Max(1, bytes);
    }

    internal NodeCacheEntry<StoredValue>? Entry { get; set; }

    internal Task Previous { get; }

    internal TaskCompletionSource Submitted { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

    public void Dispose() => _ = _turn?.TryComplete(true);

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
    }
}
