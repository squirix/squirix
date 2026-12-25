using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Runtime.Contracts;

namespace Squirix.Server.Node.Services;

/// <summary>Drains applied range reservations during one metadata tenure. Placement is a separate decision.</summary>
internal sealed class RangeHandoffWorker
{
    private static readonly TimeSpan ReportInterval = TimeSpan.FromSeconds(2);
    private static readonly TimeSpan Idle = TimeSpan.FromMilliseconds(200);
    private static readonly TimeSpan Retry = TimeSpan.FromMilliseconds(25);
    private readonly TimeProvider _clock;
    private readonly int _maximum;
    private readonly RangeBatchScheduler _scheduler;
    private readonly RangeHandoffDriver _driver;
    private readonly RangeHandoffDriver.Peers _peers;
    private readonly RangeHandoffEvents? _events;
    private long? _lastReport;
    private string? _lastError;
    private int _geometryCursor;
    private int _grantCursor;
    private int _retirementCursor;

    internal RangeHandoffWorker(TimeProvider clock, string localNode, int concurrency, RangeHandoffDriver.Peers peers, RangeHandoffEvents? events = null)
    {
        _peers = peers;
        _events = events;
        _clock = clock;
        var limit = concurrency switch { >= 4 => 4, >= 2 => 2, _ => concurrency };
        _maximum = Math.Max(1, limit);
        _scheduler = new RangeBatchScheduler(clock, limit);
        _driver = new RangeHandoffDriver(_scheduler, localNode, peers, events);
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
            var phase = RangeBatchScheduler.Classify(decision.Decision, id.After != null);
            work.Add(new RangeBatchScheduler.Work(id, phase));
        }

        // Only a published, released prefix authorizes planning its immediate successor.
        // Recreate attempts on demand. A lost CAS is reconciled from the committed catalog.
        if (catalog.Ranges.Metadata.Policy is { Paused: false, ObserveOnly: false })
        {
            if (catalog.Ranges.Metadata.Expansion?.Transfer(catalog) is { } transfer && RangeParticipant.Planning.CanPlan(catalog, transfer))
                work.Add(new RangeBatchScheduler.Work(transfer, RangeBatchScheduler.Classify(null, transfer.After != null)));

            if (RangePlacementRangeDriver.Fresh(catalog) is { } first)
                work.Add(new RangeBatchScheduler.Work(first, RangeBatchScheduler.Classify(null, first.After != null)));

            AddSuccessors(catalog, work);
        }

        return work;
    }

    internal async Task RunAsync(Func<CatalogCheckpoint?> applied, Func<CatalogHandoffLoad.Sample> pressure, CancellationToken tenure)
    {
        using var lifetime = CancellationTokenSource.CreateLinkedTokenSource(tenure);
        var token = lifetime.Token;
        var active = new List<Task<bool>>(_maximum);
        var preference = new Preference();
        try
        {
            while (!token.IsCancellationRequested && applied() is { } catalog)
            {
                var (progress, retry) = await DrainAsync(active).ConfigureAwait(false);
                var observed = pressure();
                var load = observed.Pressure | (retry ? HandoffPressure.Quorum : HandoffPressure.None);
                _scheduler.Observe(progress, load);
                if (active.Count == 0 && _scheduler.CanStart && load == HandoffPressure.None &&
                    catalog.Ranges?.Metadata.Expansion?.Split(catalog) is { } split)
                    active.Add(TryAdvanceAsync(catalog, [], token, split: split));
                var work = Pending(catalog);
                if (!retry)
                    await ScheduleAsync(catalog, work, active, preference, token).ConfigureAwait(false);

                ReportExpansion(catalog, active.Count, work.Count, in observed, retry);
                await WaitAsync(active, work.Count, token).ConfigureAwait(false);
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
                _ = await Task.WhenAll(active).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (token.IsCancellationRequested)
            {
                // All outstanding calls have finished.
            }
        }
    }

    private static void AddSuccessors(CatalogCheckpoint catalog, List<RangeBatchScheduler.Work> work)
    {
        var latest = new Dictionary<Guid, RangeDecision>();
        foreach (var item in catalog.Ranges!.Metadata.Decisions)
        {
            if (item.Published == 0 || !item.Change.IsTransfer)
                continue;
            var parent = item.Change.Parents[0].Id;
            if (!latest.TryGetValue(parent, out var previous) || previous.Published < item.Published)
                latest[parent] = item;
        }

        foreach (var item in latest.Values)
        {
            if (item.Released == 0 || item.Change.Through == null)
                continue;
            var id = RangeHandoffProof.Identity(catalog.ClusterId, item.Change) with
            {
                Attempt = Guid.NewGuid(),
                After = item.Change.Through,
                Through = null,
            };
            if (RangeParticipant.Planning.CanPlan(catalog, id))
                work.Add(new RangeBatchScheduler.Work(id, RangeBatchScheduler.Classify(null, id.After != null)));
        }
    }

    private static async ValueTask<(bool Progress, bool Retry)> DrainAsync(List<Task<bool>> active)
    {
        var progress = false;
        var retry = false;
        for (var i = active.Count - 1; i >= 0; i--)
        {
            var step = active[i];
            if (!step.IsCompleted)
                continue;

            active.RemoveAt(i);
            var advanced = await step.ConfigureAwait(false);
            progress |= advanced;
            retry |= !advanced;
        }

        return (progress, retry);
    }

    private void ReportExpansion(CatalogCheckpoint catalog, int active, int pending, in CatalogHandoffLoad.Sample pressure, bool retry)
    {
        if (_events == null || catalog.Ranges?.Metadata.Expansion is not { Completed: 0 })
            return;

        var now = _clock.GetTimestamp();
        if (_lastReport is { } last && _clock.GetElapsedTime(last, now) < ReportInterval)
            return;

        _lastReport = now;
        _events.Report(catalog, (active, pending, _scheduler.CanStart), in pressure, retry, Interlocked.Exchange(ref _lastError, null));
    }

    private Task WaitAsync(List<Task<bool>> active, int workCount, CancellationToken token)
    {
        if (active.Count == 0)
            return Task.Delay(workCount == 0 ? Idle : Retry, _clock, token);

        var pending = new Task[active.Count + 1];
        for (var i = 0; i < active.Count; i++)
            pending[i] = active[i];
        pending[^1] = Task.Delay(Retry, _clock, token);
        return Task.WhenAny(pending);
    }

    private async ValueTask ScheduleAsync(
        CatalogCheckpoint catalog,
        IReadOnlyList<RangeBatchScheduler.Work> work,
        List<Task<bool>> active,
        Preference preference,
        CancellationToken token)
    {
        var grant = ScheduleGrant(catalog, work, active, preference, token);
        var retirement = preference.Retirement ? NextRetirement(catalog, active.Count == 0) : null;
        if (active.Count == 0 && retirement is { } group)
        {
            active.Add(TryAdvanceAsync(catalog, work, token, retirement: group));
            preference.Retirement = false;
        }
        else if (active.Count == 0)
        {
            preference.Retirement = true;
        }

        var geometry = preference.Geometry || work.Count == 0 ? NextGeometry(catalog, active.Count == 0) : null;
        if (geometry != null && active.Count == 0)
        {
            active.Add(TryAdvanceAsync(catalog, work, token, geometry));
            preference.Geometry = false;
        }

        if (grant == null && retirement == null && preference.Retirement && geometry == null)
            await StartTransfersAsync(catalog, work, active, preference, token).ConfigureAwait(false);
    }

    private RangeGrantDecision? ScheduleGrant(
        CatalogCheckpoint catalog,
        IReadOnlyList<RangeBatchScheduler.Work> work,
        List<Task<bool>> active,
        Preference preference,
        CancellationToken token)
    {
        var grant = preference.Grant ? NextGrant(catalog, active.Count == 0) : null;
        if (active.Count == 0 && grant != null)
        {
            active.Add(TryAdvanceAsync(catalog, work, token, grant: grant));
            preference.Grant = false;
        }
        else if (active.Count == 0)
        {
            preference.Grant = true;
        }

        return grant;
    }

    private async ValueTask StartTransfersAsync(
        CatalogCheckpoint catalog,
        IReadOnlyList<RangeBatchScheduler.Work> work,
        List<Task<bool>> active,
        Preference preference,
        CancellationToken token)
    {
        while (active.Count < Math.Min(work.Count, _maximum))
        {
            preference.Geometry = true;
            var step = TryAdvanceAsync(catalog, work, token);

            // A saturated scheduler returns false synchronously. Do not penalize the active sender.
            if (active.Count > 0 && step.IsCompletedSuccessfully && !await step.ConfigureAwait(false))
                break;

            active.Add(step);
            if (step.IsCompleted)
                break;
        }
    }

    /// <summary>
    /// Spend one bounded turn on an existing reservation, alternating with transfer work.
    /// Failed or unavailable owners cannot keep an unrelated reservation at the back forever.
    /// </summary>
    /// <param name="catalog">The catalog checkpoint.</param>
    /// <param name="take">Whether to claim the pending work.</param>
    /// <returns>The next geometry decision, if any.</returns>
    private RangeDecision? NextGeometry(CatalogCheckpoint catalog, bool take)
    {
        if (_peers.GeometryAsync == null || catalog.Ranges == null)
            return null;

        var records = catalog.Ranges.Metadata.Decisions;
        for (var i = 0; i < records.Length; i++)
        {
            var index = (_geometryCursor + i) % records.Length;
            var decision = records[index];
            if (decision.Released != 0 || decision.Change.IsTransfer)
                continue;
            if (take)
                _geometryCursor = index + 1;
            return decision;
        }

        return null;
    }

    private RangeGrantDecision? NextGrant(CatalogCheckpoint catalog, bool take)
    {
        if (_peers.GrantAsync == null || catalog.Ranges == null)
            return null;

        var records = catalog.Ranges.Metadata.GrantDecisions;
        for (var i = 0; i < records.Length; i++)
        {
            var index = (_grantCursor + i) % records.Length;
            var decision = records[index];
            if (decision.Released != null)
                continue;
            if (take)
                _grantCursor = index + 1;
            return decision;
        }

        return null;
    }

    private Guid? NextRetirement(CatalogCheckpoint catalog, bool take)
    {
        if (_peers.RetirementAsync == null || catalog.Ranges == null)
            return null;

        var records = catalog.Ranges.Metadata.Lifecycle;
        for (var i = 0; i < records.Length; i++)
        {
            var index = (_retirementCursor + i) % records.Length;
            var record = records[index];
            if (record.Proof != null || RangeGroupLifecycle.Referenced(catalog, record.Group))
                continue;

            if (take)
                _retirementCursor = (index + 1) % records.Length;
            return record.Group;
        }

        return null;
    }

    private async Task<bool> TryAdvanceAsync(
        CatalogCheckpoint catalog,
        IReadOnlyList<RangeBatchScheduler.Work> work,
        CancellationToken token,
        RangeDecision? geometry = null,
        Guid? retirement = null,
        RangeGrantDecision? grant = null,
        RangeCatalogCommand? split = null)
    {
        try
        {
            if (split != null)
            {
                var command = new CatalogLogCommand(
                    CatalogLogCommand.RangeVersion,
                    catalog.ClusterId,
                    0,
                    0,
                    CatalogOperation.Range,
                    null,
                    null,
                    null,
                    Range: split);
                var result = await _peers.DecideAsync(command, token).ConfigureAwait(false);
                return result.Revision > catalog.Revision;
            }

            return grant switch
            {
                { } pending => await RangeGrantDriver.AdvanceAsync(catalog, pending, _peers, token).ConfigureAwait(false),
                _ when retirement is { } group => await RangeRetirementDriver.AdvanceAsync(catalog, group, _peers, token).ConfigureAwait(false),
                _ when geometry != null => await RangeGeometryDriver.AdvanceAsync(catalog, geometry, _peers, token).ConfigureAwait(false),
                _ => await _driver.AdvanceAsync(catalog, work, token).ConfigureAwait(false),
            };
        }
        catch (Exception error) when (CatalogHandoffWorker.Retryable(error) ||
            error is TimeoutException || (error is OperationCanceledException && !token.IsCancellationRequested))
        {
            if (_events != null)
            {
                var operation = (split, geometry, retirement, grant) switch
                {
                    (not null, _, _, _) => "split",
                    (_, not null, _, _) => "geometry",
                    (_, _, not null, _) => "retirement",
                    (_, _, _, not null) => "grant",
                    _ => "transfer",
                };
                _ = Interlocked.Exchange(ref _lastError, RangeHandoffEvents.DescribeRetry(operation, catalog.Revision, error));
            }

            return false;
        }
    }

    private sealed class Preference
    {
        internal bool Geometry { get; set; } = true;

        internal bool Grant { get; set; } = true;

        internal bool Retirement { get; set; } = true;
    }
}
