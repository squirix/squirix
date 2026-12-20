using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Composition;
using Squirix.Server.Node.Hosting;

namespace Squirix.Server.Node.Services;

/// <summary>Collects observations on the metadata leader only. Owns no mutation or election interface.</summary>
internal sealed class RangePlacementWorker : NodeWorkerBase
{
    private readonly TimeProvider _clock;
    private readonly CatalogHostState _catalog;
    private readonly ReplicaGroupRegistry _registry;
    private readonly RangeObservationExchange _exchange;
    private readonly RangeAdaptivePlanner _planner;
    private RangeAdaptivePlanner.Report? _latest;

    internal RangePlacementWorker(TimeProvider clock, CatalogHostState catalog, ReplicaGroupRegistry registry,
        RangeObservationExchange exchange, RangeAdaptivePlanner planner)
    {
        _clock = clock;
        _catalog = catalog;
        _registry = registry;
        _exchange = exchange;
        _planner = planner;
    }

    internal RangeAdaptivePlanner.Report? Latest => Volatile.Read(ref _latest);

    internal async Task ObserveAsync(CancellationToken token)
    {
        ulong term = Term();
        if (_catalog.Current is not { Ranges.Revision: > 0 } state || term == 0)
        {
            Volatile.Write(ref _latest, null);
            return;
        }

        var samples = await _exchange.CollectAsync(state, term, token).ConfigureAwait(false);
        token.ThrowIfCancellationRequested();
        var report = _planner.Observe(state, term, samples ?? []);
        if (Term() != term || _catalog.Current?.Revision != state.Revision)
            Volatile.Write(ref _latest, null);
        else
            Volatile.Write(ref _latest, report);
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var timer = new PeriodicTimer(RangeSamplingPolicy.Duration, _clock);
        while (await timer.WaitForNextTickAsync(stoppingToken).ConfigureAwait(false))
            await ObserveAsync(stoppingToken).ConfigureAwait(false);
    }

    private ulong Term()
    {
        if (!_registry.TryGetState(CatalogLogCommand.GroupId, out var election))
            return 0;
        var view = election.ReadRoute();
        var status = election.ObserveStatus();
        return view.Served && view.HasAuthority && !view.LedWithoutAuthority && view.HighestObservedTerm <= view.Term &&
            status.HasAuthority && election.ReadRoute() == view && status.ObservedTerm <= view.Term &&
            status.HasMajorityContact ? view.Term : 0;
    }
}
