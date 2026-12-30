using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Errors;

namespace Squirix.Server.Node.Services;

/// <summary>Collects independent handoff records while the first caller acquires the owning group's commit gate.</summary>
/// <typeparam name="TCommand">The proposed handoff command.</typeparam>
/// <typeparam name="TResult">The result of one command in the run.</typeparam>
[ThreadSafe]
internal sealed class HandoffCommitQueue<TCommand, TResult>
{
    private readonly Lock _sync = new();
    private Cohort? _pending;

    internal void Detach(Cohort batch)
    {
        lock (_sync)
        {
            if (ReferenceEquals(_pending, batch))
                _pending = null;
        }
    }

    internal (Cohort? Batch, int Offset, bool Leads) Join(TCommand command, int bytes)
    {
        if (bytes > HandoffCommitBounds.MaximumBytes)
            return (null, -1, false);

        lock (_sync)
        {
            var leads = _pending == null;
            var batch = _pending ??= new Cohort();
            var offset = batch.Commands.Count;
            if (offset >= HandoffCommitBounds.MaximumItems || bytes > HandoffCommitBounds.MaximumBytes - batch.Bytes)
                return (null, -1, false);

            batch.Commands.Add(command);
            batch.Bytes += bytes;
            _ = batch.Partner?.TrySetResult();
            return (batch, offset, leads);
        }
    }

    internal async Task<TResult?> SubmitAsync(
        TCommand command,
        int bytes,
        Func<Cohort, CancellationToken, Task<TResult[]>> commit,
        TimeSpan duration,
        TimeProvider clock,
        CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        var (batch, offset, leads) = Join(command, bytes);
        if (batch == null)
            return default;

        if (leads)
            await LeadAsync(batch, commit, duration, clock).ConfigureAwait(false);

        var waitToken = leads ? CancellationToken.None : token;
        var results = await batch.Completion.Task.WaitAsync(waitToken).ConfigureAwait(false);
        return results[offset];
    }

    internal Task WaitForPartnerAsync(Cohort batch, TimeSpan window, TimeProvider clock, CancellationToken token)
    {
        lock (_sync)
        {
            if (batch.Commands.Count > 1 || !ReferenceEquals(_pending, batch))
                return Task.CompletedTask;

            var partner = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            batch.Partner = partner;
            return Task.WhenAny(partner.Task, Task.Delay(window, clock, token));
        }
    }

    private async Task LeadAsync(Cohort batch, Func<Cohort, CancellationToken, Task<TResult[]>> commit, TimeSpan duration, TimeProvider clock)
    {
        using var budget = new CancellationTokenSource(duration, clock);
        try
        {
            var results = await commit(batch, budget.Token).ConfigureAwait(false);
            batch.Completion.SetResult(results);
        }
        catch (OperationCanceledException) when (budget.IsCancellationRequested)
        {
            batch.Completion.SetException(ServerOpContract.TooManyRequests(ReplicaGroupCommitter.CommitBudgetRefusalReason));
        }
        catch (Exception error)
        {
            batch.Completion.SetException(error);
        }
        finally
        {
            Detach(batch);
        }
    }

    internal sealed class Cohort
    {
        internal int Bytes { get; set; }

        internal List<TCommand> Commands { get; } = [];

        internal TaskCompletionSource<TResult[]> Completion { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal TaskCompletionSource? Partner { get; set; }
    }
}
