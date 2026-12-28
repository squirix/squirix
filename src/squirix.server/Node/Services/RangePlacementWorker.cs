using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Composition;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Utils;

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

    internal async Task<bool> ApplyPolicyAsync(PlacementPolicy edit, CancellationToken token)
    {
        var (state, leader) = await ReadCatalogAsync(token).ConfigureAwait(false);
        if (edit.Update(state) is not { Policy: { } desired } update)
            return false;
        if (state.Ranges!.Metadata.Policy == desired)
            return true;

        var (_, matches) = await CommitPlacementAsync(leader, state, update, token).ConfigureAwait(false);
        return matches;
    }

    internal async Task<bool> AssignReplicaAsync(PlacementHost candidate, CatalogLearnerPlan plan, CancellationToken token)
    {
        var (state, leader) = await ReadCatalogAsync(token).ConfigureAwait(false);
        if (!candidate.Enrolled || candidate.ClusterId != state.ClusterId || state.Membership?.FindAdmission(plan.CandidateNodeId) is not { } admitted ||
            admitted.OperationId != candidate.AdmissionId || admitted.Node.Incarnation != candidate.Incarnation)
            return false;

        if (state.Groups?.FindPlacement(plan.GroupId) is not { } placement)
            return false;
        if (GroupCommands.FindAssignment(placement, plan) != null)
            return true;
        if (GroupCommands.Assign(state, plan, candidate.CatalogRevision) is not { } command)
            return false;

        var result = await leader.CommitCatalogAsync(command, token).ConfigureAwait(false);
        return result.Groups?.FindPlacement(plan.GroupId)?.Learner?.Plan == plan;
    }

    internal async Task<SquirixNodeRemovalStatus> BeginRemovalAsync(CatalogRemovalRequest request, CancellationToken token)
    {
        var (state, leader) = await ReadCatalogAsync(token).ConfigureAwait(false);
        var removal = new RemoveNodeCommand(request, _catalog.Manifest);
        if (removal.Prepare(state, out var command) is { } existing)
            return existing.RemovalStatus!;

        var applied = await leader.CommitCatalogAsync(command!, token).ConfigureAwait(false);
        return removal.Evaluate(applied).RemovalStatus!;
    }

    internal async Task<Guid?> DeclareGroupAsync(Guid cluster, Guid operation, string preferred, IReadOnlyList<string> voters, CancellationToken token)
    {
        if (cluster == Guid.Empty || operation == Guid.Empty || voters.Count is < 3 or > 5)
            return null;

        CatalogGroupPlan plan;
        try
        {
            plan = RangeGroupAllocation.CreateOnline(cluster, operation, preferred, [.. voters]);
        }
        catch (InvalidDataException)
        {
            return null;
        }

        var (state, leader) = await ReadCatalogAsync(token).ConfigureAwait(false);
        if (state.ClusterId != cluster)
            return null;

        if (state.Groups?.FindPlan(plan.GroupId) == null)
        {
            if (GroupCommands.Declare(state, plan) is not { } command)
                return null;

            // The replicated declaration rechecks admission against the state at its log index.
            state = await leader.CommitCatalogAsync(command, token).ConfigureAwait(false);
        }

        return state.Groups?.FindPlan(plan.GroupId)?.Matches(plan) == true && !RangeGroupLifecycle.IsDraining(state, plan.GroupId) ? plan.GroupId : null;
    }

    internal async Task<bool> EnrollHostAsync(PlacementHost edit, CancellationToken token)
    {
        var (state, leader) = await ReadCatalogAsync(token).ConfigureAwait(false);
        if (edit.Update(state) is not { } update)
            return false;

        var (_, matches) = await CommitPlacementAsync(leader, state, update, token).ConfigureAwait(false);
        return matches;
    }

    internal async Task<bool> ExpandAsync(PlacementPolicy snapshot, Guid target, CancellationToken token)
    {
        if (target == Guid.Empty)
            return false;

        var (state, leader) = await ReadCatalogAsync(token).ConfigureAwait(false);
        if (snapshot.ClusterId != state.ClusterId)
            return false;
        if (state.Ranges!.Metadata.Expansion is { } existing)
            return existing.Target == target;
        if (snapshot.CatalogRevision != state.Revision || snapshot.PolicyRevision != state.Ranges.Metadata.Policy.Revision ||
            GroupCommands.Expand(state, target) is not { } command)
            return false;

        var applied = await leader.CommitCatalogAsync(command, token).ConfigureAwait(false);
        return applied.Ranges?.Metadata.Expansion?.Target == target;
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

    internal async Task<PlacementHost> ReadHostAsync(string nodeId, CancellationToken token)
    {
        var (state, _) = await ReadCatalogAsync(token).ConfigureAwait(false);
        return new PlacementHost(state, nodeId);
    }

    internal async Task<PlacementPolicy> ReadPolicyAsync(CancellationToken token)
    {
        var (state, _) = await ReadCatalogAsync(token).ConfigureAwait(false);
        var observation = "Unknown";
        if (Latest is { OldestSample: { } oldest } report && report.Revision == state.Revision && report.Term == Term() && RangePlacementFence.Fresh(_clock, oldest))
            observation = report.Admission?.ToString() ?? Enum.GetName(report.Status) ?? $"{report.Status:D}";

        return new PlacementPolicy(state, observation);
    }

    internal async Task<ClusterReadView> ReadViewAsync(
        ClusterCollection collection,
        Guid? expectedClusterId,
        bool confirmed,
        ClusterPageQuery? page,
        CancellationToken token)
    {
        if (expectedClusterId is { } expected && expected != _catalog.Manifest.ClusterId)
            return new ClusterReadView(ClusterReadStatus.ClusterIdMismatch);

        if (collection == ClusterCollection.Operation && page?.OperationKey == null)
            return new ClusterReadView(ClusterReadStatus.InvalidOperationReference);
        if (page?.OperationKey is { } key && key.ClusterId != _catalog.Manifest.ClusterId)
            return new ClusterReadView(ClusterReadStatus.ClusterIdMismatch);

        if (page != null && !ClusterTopologyReader.IsValidPage(page, collection, _catalog.Manifest.ClusterId))
            return new ClusterReadView(ClusterReadStatus.InvalidPage);

        var cursor = Events.Capture(collection);
        var current = _catalog.Current;
        if (confirmed)
        {
            if (current?.Ranges is not { Revision: > 0 })
                return new ClusterReadView(ClusterReadStatus.CatalogNotReady);

            var read = await ConfirmCatalogAsync(token).ConfigureAwait(false);
            if (read == null)
                return new ClusterReadView(ClusterReadStatus.NotCatalogLeader);

            current = read.Value.State;
        }

        if (page != null)
            return await ClusterTopologyReader.ReadPageAsync(_catalog, current, collection, page, _registry, _clock, token).ConfigureAwait(false);

        if (ClusterTopologyReader.ExceedsLimit(current, collection))
            return new ClusterReadView(ClusterReadStatus.ProjectionTooLarge, current);

        var topology = await ClusterTopologyReader.ReadAsync(_catalog, current, confirmed, _registry, _clock, token).ConfigureAwait(false);
        return new ClusterReadView(ClusterReadStatus.Success, current) { Topology = topology, EventCursor = cursor };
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

    private async Task<(CatalogCheckpoint State, ReplicaGroupCommitter Leader)> ReadCatalogAsync(CancellationToken token)
    {
        return await ConfirmCatalogAsync(token).ConfigureAwait(false) ??
               ThrowHelper.Throw<(CatalogCheckpoint, ReplicaGroupCommitter)>(new InvalidOperationException("Placement controls require the current catalog leader."));
    }

    private async Task<(CatalogCheckpoint State, ReplicaGroupCommitter Leader)?> ConfirmCatalogAsync(CancellationToken token)
    {
        if (_committers.FindAuthorized(CatalogLogCommand.GroupId) is { Tenure: { Authorized: true } tenure } leader)
        {
            await leader.ConfirmReadAsync(token).ConfigureAwait(false);
            if (leader.Applier.Catalog?.Current is { Ranges.Revision: > 0 } current && ReferenceEquals(leader.Tenure, tenure) && tenure.Authorized && Term() == tenure.Term)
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
