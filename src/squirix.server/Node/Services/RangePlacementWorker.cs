using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Clustering;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Composition;
using Squirix.Server.Node.Hosting;

namespace Squirix.Server.Node.Services;

/// <summary>Collects observations and proposes one eligible plan under the same metadata tenure.</summary>
internal sealed partial class RangePlacementWorker : NodeWorkerBase
{
    private readonly EvaluationCoordinator _evaluations = new();
    private readonly LeadershipTransfers _transfers = new();
    private readonly CatalogHandoffPeerClient _peers;
    private readonly CatalogHostState _catalog;
    private readonly TimeProvider _clock;
    private readonly ReplicaGroupCommitters _committers;
    private readonly RangeObservationExchange _exchange;
    private readonly RangeAdaptivePlanner _planner;
    private readonly ReplicaGroupRegistry _registry;
    private RangeAdaptivePlanner.Report? _latest;

    internal RangePlacementWorker(
        TimeProvider clock,
        CatalogHostState catalog,
        ReplicaGroupRegistry registry,
        RangeObservationExchange exchange,
        RangeAdaptivePlanner planner,
        ReplicaGroupCommitters committers,
        CatalogHandoffPeerClient peers)
    {
        _peers = peers;
        Events = new ClusterEventSource(catalog, registry, clock);
        _clock = clock;
        _catalog = catalog;
        _registry = registry;
        _exchange = exchange;
        _planner = planner;
        _committers = committers;
    }

    internal bool SupportsRebalance => _catalog.Manifest.EnablePlacementEvaluations;

    internal bool SupportsLeadershipTransfer => _catalog.Manifest.EnableLeadershipTransfers;

    internal ClusterEventSource Events { get; }

    internal RangeAdaptivePlanner.Report? Latest => Volatile.Read(ref _latest);

    internal static CatalogLogCommand? Proposal(CatalogCheckpoint state, ulong term, RangeAdaptivePlanner.Report report)
    {
        if (term == 0 || report.Term != term || report.Revision != state.Revision || report.Status != RangePlacementHistory.Result.Accepted || report.Choice is not { } choice ||
            choice.Id != Guid.Empty || state.Ranges?.Metadata.Placement is not { Pending: null } queue)
            return null;

        var intent = choice with { Id = Guid.NewGuid() };
        return intent.HasShape() && intent.Eligible(state)
            ? new CatalogLogCommand(
                CatalogLogCommand.RangeVersion,
                state.ClusterId,
                0,
                0,
                CatalogOperation.PlacementIntent,
                null,
                null,
                null,
                Intent: new RangePlacementIntentCommand(state.Revision, intent, AfterCooldown: queue.CompletedAt))
            : null;
    }

    internal async Task ObserveAsync(CancellationToken token)
    {
        using var lease = await _evaluations.Gate.LockAsync(token).ConfigureAwait(false);
        if (_catalog.Current?.Ranges?.Metadata.PendingEvaluation != null)
        {
            await _evaluations.ReconcileAsync(this, token).ConfigureAwait(false);
            return;
        }

        await ObservePeriodicAsync(token).ConfigureAwait(false);
    }

    internal PlacementPolicy ProjectPolicy(CatalogCheckpoint state)
    {
        var observation = "Unknown";
        if (Latest is { } report && report.IsCurrent(state.Revision, Term(), _clock))
            observation = report.Admission?.ToString() ?? Enum.GetName(report.Status) ?? $"{report.Status:D}";

        return new PlacementPolicy(state, observation);
    }

    internal async Task<ClusterReadView> ReadViewAsync(
        ClusterCollection collection,
        Guid? expectedClusterId,
        bool confirmed,
        PageQuery? page,
        CancellationToken token)
    {
        if (expectedClusterId is { } expected && expected != _catalog.Manifest.ClusterId)
            return new ClusterReadView(ReadStatus.ClusterIdMismatch);

        if (collection == ClusterCollection.Operation && page?.OperationKey == null)
            return new ClusterReadView(ReadStatus.InvalidOperationReference);
        if (page?.OperationKey is { } key && key.ClusterId != _catalog.Manifest.ClusterId)
            return new ClusterReadView(ReadStatus.ClusterIdMismatch);

        if (page != null && !ClusterTopologyReader.IsValidPage(page, collection, _catalog.Manifest.ClusterId))
            return new ClusterReadView(ReadStatus.InvalidPage);

        var view = await ReadCatalogAsync(collection, confirmed, page, token).ConfigureAwait(false);
        if (view is { Status: ReadStatus.Success, Checkpoint: { } state } && Latest is { Observations: { } samples } report &&
            report.IsCurrent(state.Revision, Term(), _clock))
        {
            view.Observations = samples;
            samples.Apply(view, _catalog.LocalNodeId);
        }

        return view;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var timer = new PeriodicTimer(RangeSamplingPolicy.Duration, _clock);
        while (await timer.WaitForNextTickAsync(stoppingToken).ConfigureAwait(false))
        {
            Events.Sample();
            await ObserveAsync(stoppingToken).ConfigureAwait(false);
        }
    }

    private async Task<ClusterReadView> ReadCatalogAsync(ClusterCollection collection, bool confirmed, PageQuery? page, CancellationToken token)
    {
        var cursor = Events.Capture(collection);
        var current = _catalog.Current;
        if (confirmed)
        {
            if (current?.Ranges is not { Revision: > 0 })
                return new ClusterReadView(ReadStatus.CatalogNotReady);

            var read = await ConfirmCatalogAsync(token).ConfigureAwait(false);
            if (read == null)
                return new ClusterReadView(ReadStatus.NotCatalogLeader);

            current = read.Value.State;
        }

        if (page != null)
            return await ClusterTopologyReader.ReadPageAsync(_catalog, current, collection, page, _registry, _clock, token).ConfigureAwait(false);

        if (ClusterTopologyReader.ExceedsLimit(current, collection))
            return new ClusterReadView(ReadStatus.ProjectionTooLarge, current) { EventCursor = cursor };

        var topology = await ClusterTopologyReader.ReadAsync(_catalog, current, _registry, _clock, token).ConfigureAwait(false);
        return new ClusterReadView(ReadStatus.Success, current) { Topology = topology, IsTopologyConfirmed = confirmed, EventCursor = cursor };
    }

    private async Task ObservePeriodicAsync(CancellationToken token)
    {
        var term = Term();
        if (_catalog.Current is not { Ranges: { Revision: > 0, Metadata.Removal: null } } state || term == 0)
        {
            Volatile.Write(ref _latest, null);
            return;
        }

        _ = _transfers.CoolingDown(_clock, state.Ranges.Metadata.Placement, term);
        var samples = await _exchange.CollectAsync(state, term, token).ConfigureAwait(false);
        token.ThrowIfCancellationRequested();
        var report = _planner.Observe(state, term, samples ?? [], true) with
        {
            OldestSample = RangePlacementFence.SampleTime(samples),
            Observations = ClusterObservations.Create(samples, _clock),
        };
        if (Term() != term || _catalog.Current?.Revision != state.Revision)
        {
            Volatile.Write(ref _latest, null);
            return;
        }

        Volatile.Write(ref _latest, report);
        var withdrawal = _exchange.Reservations.Observe(state, term, samples);
        if (samples == null || (withdrawal ?? Proposal(state, term, report)) is not { Intent: { } proposal } command)
            return;

        var veto = withdrawal == null ? RangePlacementAdmission.Check(state, proposal.Intent, samples, _clock) : RangePlacementAdmission.Veto.None;
        if (veto != RangePlacementAdmission.Veto.None)
        {
            Volatile.Write(ref _latest, report with { Admission = veto });
            return;
        }

        if (_committers.FindAuthorized(CatalogLogCommand.GroupId) is not { Tenure: { Authorized: true } tenure } metadata || tenure.Term != term)
            return;

        var fence = new RangePlacementFence(tenure, state, _clock, report.OldestSample!.Value);
        using var lifetime = CancellationTokenSource.CreateLinkedTokenSource(token, tenure.Token);
        try
        {
            await metadata.ConfirmReadAsync(lifetime.Token).ConfigureAwait(false);
            if (fence.Current(metadata.Tenure, metadata.Applier.Catalog?.Current))
                _ = await metadata.CommitCatalogAsync(command, fence, lifetime.Token).ConfigureAwait(false);
        }
        catch (Exception error) when (!token.IsCancellationRequested && (CatalogHandoffWorker.Retryable(error) || error is TimeoutException or OperationCanceledException))
        {
            // An ambiguous append is reconciled from the committed queue, never resubmitted from this sample.
            Volatile.Write(ref _latest, null);
        }
    }

    private async Task<(CatalogCheckpoint State, ReplicaGroupCommitter Leader)?> ConfirmCatalogAsync(CancellationToken token)
    {
        if (_committers.FindAuthorized(CatalogLogCommand.GroupId) is { Tenure: { Authorized: true } tenure } leader)
        {
            try
            {
                await leader.ConfirmReadAsync(token).ConfigureAwait(false);
            }
            catch (ServerCallException error) when (StaleTermClassifier.IsStaleRoute(error))
            {
                token.ThrowIfCancellationRequested();
                return null;
            }

            if (leader.Applier.Catalog?.Current is { Ranges.Revision: > 0 } current && tenure.ConfirmsRead(Term(), leader.Tenure))
                return (current, leader);
        }

        return null;
    }

    private ulong Term()
    {
        if (!_registry.TryGetState(CatalogLogCommand.GroupId, out var election))
            return 0;
        var view = election.ReadRoute();
        var (_, hasAuthority, hasMajorityContact, observedTerm) = election.ObserveStatus();
        var authorized = view is { Served: true, HasAuthority: true, LedWithoutAuthority: false } && view.HighestObservedTerm <= view.Term && hasAuthority &&
                         election.ReadRoute() == view && observedTerm <= view.Term && hasMajorityContact;
        return authorized ? view.Term : 0;
    }
}
