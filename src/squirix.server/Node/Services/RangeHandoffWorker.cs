using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;

namespace Squirix.Server.Node.Services;

/// <summary>Drains applied range reservations during one metadata tenure. Placement is a separate decision.</summary>
internal sealed class RangeHandoffWorker
{
    private static readonly TimeSpan Idle = TimeSpan.FromMilliseconds(200);
    private static readonly TimeSpan Retry = TimeSpan.FromMilliseconds(25);
    private readonly TimeProvider _clock;
    private readonly int _maximum;
    private readonly RangeBatchScheduler _scheduler;
    private readonly RangeHandoffDriver _driver;

    internal RangeHandoffWorker(TimeProvider clock, string localNode, int concurrency, RangeHandoffDriver.Peers peers)
    {
        _clock = clock;
        _maximum = concurrency >= 4 ? 4 : concurrency >= 2 ? 2 : 1;
        _scheduler = new RangeBatchScheduler(clock, _maximum);
        _driver = new RangeHandoffDriver(_scheduler, localNode, peers);
    }

    internal static IReadOnlyList<RangeBatchScheduler.Work> Pending(CatalogCheckpoint catalog)
    {
        if (catalog.Ranges == null || catalog.Groups == null)
            return [];

        var work = new List<RangeBatchScheduler.Work>();
        foreach (var decision in catalog.Ranges.Metadata.Decisions)
        {
            if (decision.Released != 0 || !decision.Change.IsTransfer)
                continue;

            var id = RangeHandoffProof.Identity(catalog.ClusterId, decision.Change);
            var phase = decision.Decision == 0 ? RangeBatchScheduler.Phase.Frozen : RangeBatchScheduler.Phase.Decided;
            work.Add(new(id, phase));
        }

        return work;
    }

    internal async Task RunAsync(Func<CatalogCheckpoint?> applied, Func<HandoffPressure> pressure, CancellationToken tenure)
    {
        using var lifetime = CancellationTokenSource.CreateLinkedTokenSource(tenure);
        var token = lifetime.Token;
        var active = new List<Task<bool>>(_maximum);
        try
        {
            while (!token.IsCancellationRequested && applied() is { } catalog)
            {
                bool progress = false;
                bool retry = false;
                for (int i = active.Count - 1; i >= 0; i--)
                {
                    var step = active[i];
                    if (!step.IsCompleted)
                        continue;

                    active.RemoveAt(i);
                    bool advanced = await step.ConfigureAwait(false);
                    progress |= advanced;
                    retry |= !advanced;
                }

                _scheduler.Observe(progress, pressure() | (retry ? HandoffPressure.Quorum : HandoffPressure.None));
                var work = Pending(catalog);
                while (!retry && active.Count < Math.Min(work.Count, _maximum))
                {
                    var step = TryAdvanceAsync(catalog, work, token);
                    // A saturated scheduler returns false synchronously. Do not penalize the active sender.
                    if (active.Count > 0 && step.IsCompletedSuccessfully && !await step.ConfigureAwait(false))
                        break;

                    active.Add(step);
                    if (step.IsCompleted)
                        break;
                }

                if (active.Count == 0)
                {
                    await Task.Delay(work.Count == 0 ? Idle : Retry, _clock, token).ConfigureAwait(false);
                    continue;
                }

                var pending = new Task[active.Count + 1];
                for (int i = 0; i < active.Count; i++)
                    pending[i] = active[i];
                pending[^1] = Task.Delay(Retry, _clock, token);
                _ = await Task.WhenAny(pending).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) when (tenure.IsCancellationRequested)
        {
            // The replacement leader reads the applied catalog and participant logs again.
        }
        finally
        {
            await lifetime.CancelAsync().ConfigureAwait(false);
            try
            {
                await Task.WhenAll(active).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (token.IsCancellationRequested)
            {
                // All outstanding calls have finished.
            }
        }
    }

    private async Task<bool> TryAdvanceAsync(CatalogCheckpoint catalog, IReadOnlyList<RangeBatchScheduler.Work> work, CancellationToken token)
    {
        try
        {
            return await _driver.AdvanceAsync(catalog, work, token).ConfigureAwait(false);
        }
        catch (Exception error) when (CatalogHandoffWorker.Retryable(error) ||
            error is TimeoutException || (error is OperationCanceledException && !token.IsCancellationRequested))
        {
            return false;
        }
    }
}
