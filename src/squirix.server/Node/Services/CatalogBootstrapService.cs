using System;
using System.Collections.Immutable;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.ClusterRuntime.Transport;
using Squirix.Server.Composition;
using Squirix.Server.Errors;
using Squirix.Server.Node.Hosting;
using BootstrapStep = Squirix.Server.Node.Services.CatalogBootstrapProgress.Step;

namespace Squirix.Server.Node.Services;

/// <summary>Reconciles committed membership with local placement and the initial serving ranges.</summary>
internal sealed class CatalogBootstrapService : NodeWorkerBase
{
    private static readonly TimeSpan PendingTransferSync = TimeSpan.FromMilliseconds(25);
    private static readonly TimeSpan RetryInterval = TimeSpan.FromMilliseconds(200);
    private readonly ReplicaGroupAppliers _appliers;
    private readonly CatalogHostState _catalog;
    private readonly TimeProvider _clock;
    private readonly ReplicaGroupCommitters _committers;
    private readonly CatalogLearnerProofObserver _learners;
    private readonly Func<CatalogGroupPlan, CancellationToken, Task<CatalogGroupProof?>> _observe;
    private readonly Action<ServerPeer> _registerPeer;
    private readonly ReplicaGroupRegistry _registry;
    private readonly Func<string, CancellationToken, Task<bool>> _retireLeadership;
    private readonly Func<string, ValueTask> _retirePeer;
    private readonly CatalogSeedClient _seedClient;
    private bool _metadataRetired;

    internal CatalogBootstrapService(
        CatalogHostState catalog,
        (ReplicaGroupRegistry Registry, ReplicaGroupAppliers Appliers) replication,
        ReplicaGroupCommitters committers,
        (Action<ServerPeer> Register, Func<string, ValueTask> Retire) peers,
        TimeProvider clock,
        CatalogSeedClient seedClient,
        CatalogLearnerProofObserver learners)
    {
        _catalog = catalog;
        (_registry, _appliers) = replication;
        _committers = committers;
        _clock = clock;
        (_registerPeer, _retirePeer) = peers;
        _seedClient = seedClient;
        _learners = learners;
        _observe = ObserveAsync;
        _retireLeadership = committers.RetireAsync;
    }

    internal static bool BootstrapAdvanced(CatalogCheckpoint? before, CatalogCheckpoint after, CatalogLogCommand command) =>

        // A rejected proposal can advance the log index without advancing bootstrap.
        command.Operation switch
        {
            CatalogOperation.Genesis => before?.Membership == null && after.Membership != null,
            CatalogOperation.DeclareGroup when command.Plan is { } plan => before?.Groups?.FindPlan(plan.GroupId) == null &&
                                                                           after.Groups?.FindPlan(plan.GroupId)?.Matches(plan) == true,
            CatalogOperation.GroupReady when command.Proof is { } proof => before?.Groups?.HasProof(proof.GroupId) != true &&
                                                                           after.Groups?.FindPlacement(proof.GroupId)?.Proof == proof,
            _ => false,
        };

    internal static async Task<CatalogLogCommand?> NextPlacementAsync(
        CatalogLogCommand genesis,
        CatalogCheckpoint current,
        ImmutableArray<CatalogGroupPlan> plans,
        Func<CatalogGroupPlan, CancellationToken, Task<CatalogGroupProof?>> observe,
        CancellationToken token)
    {
        var groups = current.Groups;
        var pending = genesis with { GenesisDigest = null };
        foreach (var plan in plans)
        {
            if (groups?.FindPlan(plan.GroupId) == null)
                return pending with { Operation = CatalogOperation.DeclareGroup, Plan = plan };
        }

        var owners = ImmutableArray.CreateBuilder<Guid>(plans.Length);
        foreach (var plan in plans)
        {
            if (!groups!.HasProof(plan.GroupId))
            {
                token.ThrowIfCancellationRequested();
                if (await observe(plan, token).ConfigureAwait(false) is { } ready)
                    return pending with { Operation = CatalogOperation.GroupReady, Proof = ready };

                continue;
            }

            owners.Add(plan.GroupId);
        }

        if (owners.Count != plans.Length)
            return null;

        var ids = ImmutableArray.CreateBuilder<Guid>(plans.Length);
        for (var i = 0; i < plans.Length; i++)
            ids.Add(RangeGroupAllocation.InitialRangeId(current.ClusterId, i));

        var placement = new RangeCatalogCommand(RangeCatalogAction.Initial, current.Revision, Owners: owners.MoveToImmutable(), Ids: ids.MoveToImmutable());
        return pending with { Operation = CatalogOperation.Range, Range = placement };
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        try
        {
            await RunReconciliationAsync(stoppingToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            // The host stopped this worker.
        }
    }

    private bool IsExpansionGroup(CatalogGroupPlan plan)
    {
        foreach (var genesisNode in _catalog.Manifest.Members)
        {
            if (string.Equals(genesisNode.NodeId, plan.PreferredLeader, StringComparison.Ordinal))
                return false;
        }

        return true;
    }

    private async Task<CatalogLogCommand?> LearnerProgressAsync(CatalogLogCommand genesis, CatalogGroupDirectory? groups, CancellationToken token)
    {
        if (groups == null)
            return null;

        foreach (var placement in groups.Placements)
        {
            if (placement.Learner is not { Promotion: null } learner)
                continue;

            if (learner.Proof == null && await _learners.ObserveAsync(placement.EffectivePlan, learner.Plan, token).ConfigureAwait(false) is { } proof)
                return genesis with { Operation = CatalogOperation.LearnerReady, GenesisDigest = null, LearnerProof = proof };

            if (learner.Proof != null)
            {
                // A candidate may fail after final configuration commit. The final majority
                // still has the proof needed to publish the new voting configuration.
                var promotion = genesis.Version == CatalogLogCommand.RangeVersion
                    ? await _learners.ObserveRelocationAsync(placement, token).ConfigureAwait(false)
                    : await _learners.ObservePromotionAsync(placement.EffectivePlan, learner, token).ConfigureAwait(false);
                if (promotion != null)
                    return genesis with { Operation = CatalogOperation.LearnerPromoted, GenesisDigest = null, LearnerPromotion = promotion };
            }
        }

        return null;
    }

    private async Task<CatalogLogCommand?> MetadataProgressAsync(CatalogLogCommand genesis, CatalogCheckpoint current, CancellationToken token)
    {
        var request = genesis with { GenesisDigest = null };
        if (CatalogMetadataLearners.Pending(current.MetadataLearners) is { } learner)
        {
            var voters = current.MetadataVoting?.Voters ?? _registry.MetadataGenesisVoters;
            return learner.Proof == null &&
                await _learners.ObserveAsync(CatalogLogCommand.GroupId, voters, learner.Plan, token).ConfigureAwait(false) is { } proof &&
                proof.CommitIndex >= learner.Revision
                    ? request with { Operation = CatalogOperation.MetadataLearnerReady, LearnerProof = proof }
                    : null;
        }

        if (current.Ranges?.Metadata.Removal is { } removal)
            return removal.NextAssignment(current);

        var plan = _catalog.ProposedMetadataLearner;
        return plan != null && CatalogMetadataLearners.CanAssign(current, plan, _catalog.Manifest)
            ? request with { Operation = CatalogOperation.AssignMetadataLearner, Learner = plan }
            : null;
    }

    private async Task<CatalogGroupProof?> ObserveAsync(CatalogGroupPlan plan, CancellationToken token)
    {
        if (!_registry.TryGetLog(plan.StorageId, out var log))
            return null;

        var status = await log.GetStatusAsync(token).ConfigureAwait(false);
        return status.CurrentTerm < 2
            ? null
            : await _catalog.ObserveGroupAsync(plan.GroupId, log, status.CurrentTerm, token).ConfigureAwait(false);
    }

    private async Task<CatalogLogCommand?> ObserveNewGroupsAsync(CatalogLogCommand genesis, CatalogGroupDirectory? groups, CancellationToken token)
    {
        if (groups == null)
            return null;

        foreach (var placement in groups.Placements)
        {
            if (placement.Proof == null && await _learners.ObserveReadyAsync(placement.Plan, token).ConfigureAwait(false) is { } ready)
                return genesis with { Operation = CatalogOperation.GroupReady, GenesisDigest = null, Proof = ready };
        }

        return null;
    }

    private async Task OpenLocalGroupsAsync(string nodeId, CatalogCheckpoint? current, CancellationToken token)
    {
        if (current?.Groups is not { } groups)
            return;

        foreach (var placement in groups.Placements)
        {
            var groupId = placement.StorageId;
            if (!placement.IsAssigned(nodeId) || RangeGroupLifecycle.IsRetired(current, placement.Plan.GroupId))
            {
                _ = await _registry.RetireCatalogGroupAsync(groupId, _retireLeadership, token).ConfigureAwait(false);

                continue;
            }

            if (!_registry.TryGetLog(groupId, out _))
                await _registry.AddCatalogGroupAsync(placement, token, restoreStartupPreference: IsExpansionGroup(placement.Plan)).ConfigureAwait(false);
        }
    }

    private async Task<BootstrapStep> ReconcilePlacementAsync(
        ReplicaGroupCommitter committer,
        CatalogLogCommand genesis,
        CatalogCheckpoint? current,
        ImmutableArray<CatalogGroupPlan> plans,
        CancellationToken token)
    {
        try
        {
            if (current?.Ranges is { Revision: > 0 })
            {
                var maintenance = await MetadataProgressAsync(genesis, current, token).ConfigureAwait(false) ??
                                  await ObserveNewGroupsAsync(genesis, current.Groups, token).ConfigureAwait(false) ??
                                  await LearnerProgressAsync(genesis, current.Groups, token).ConfigureAwait(false);
                if (maintenance != null)
                    _ = await committer.CommitCatalogAsync(maintenance, token).ConfigureAwait(false);
                return BootstrapStep.Waiting;
            }

            var tenure = committer.Tenure;
            var command = current?.Membership == null ? genesis : await NextPlacementAsync(genesis, current, plans, _observe, token).ConfigureAwait(false);
            if (command == null)
                return BootstrapStep.Waiting;

            var applied = await committer.CommitCatalogAsync(command, token).ConfigureAwait(false);
            return ReferenceEquals(tenure, committer.Tenure) && BootstrapAdvanced(current, applied, command)
                ? BootstrapStep.Advanced
                : BootstrapStep.Retry;
        }
        catch (ServerCallException exception) when (exception.StatusCode is FrameStatus.Unavailable or FrameStatus.FailedPrecondition)
        {
            // The next pass observes the new elected term.
        }
        catch (SquirixException exception) when (exception.Code is SquirixErrorCode.CommitOutcomeUnknown or SquirixErrorCode.TooManyRequests)
        {
            // The next pass observes the exact applied state or retries the stable operation.
        }

        return BootstrapStep.Retry;
    }

    private async ValueTask RegisterAdmittedPeersAsync(CatalogMembership membership, string self)
    {
        foreach (var admission in membership.Admissions)
        {
            var peer = admission.Node;
            if (membership.IsRetired(peer.NodeId))
                await _retirePeer(peer.NodeId).ConfigureAwait(false);
            else if (!string.Equals(peer.NodeId, self, StringComparison.Ordinal))
                _registerPeer(new ServerPeer { NodeId = peer.NodeId, Uri = peer.NativeAddress, InterNodeUri = peer.PeerAddress });
        }
    }

    private async Task RunReconciliationAsync(CancellationToken stoppingToken)
    {
        if (_catalog.Genesis is not { } genesis)
            throw new InvalidOperationException("The catalog bootstrap worker requires an authenticated cluster identity.");

        if (genesis.Manifest.Version != GenesisManifest.RangeVersion)
            throw new InvalidOperationException("Bootstrap requires a range cluster manifest.");

        var request = new CatalogLogCommand(CatalogLogCommand.RangeVersion, genesis.Manifest.ClusterId, 0, 0, CatalogOperation.Genesis, genesis.Digest, null, null);
        var plans = RangeGroupAdmission.Initial(genesis.Manifest);
        var registeredMembership = 0UL;
        while (!stoppingToken.IsCancellationRequested)
        {
            var current = _catalog.Current;
            if (current?.Membership is { } membership && membership.Revision > registeredMembership)
            {
                await RegisterAdmittedPeersAsync(membership, _catalog.LocalNodeId).ConfigureAwait(false);
                registeredMembership = membership.Revision;
            }

            await UpdateLocalMetadataAsync(stoppingToken).ConfigureAwait(false);
            if (_catalog.LocalAdmission == CatalogJoinStatus.Accepted)
                await OpenLocalGroupsAsync(_catalog.LocalNodeId, _catalog.Current, stoppingToken).ConfigureAwait(false);
            var step = _committers.FindAuthorized(CatalogLogCommand.GroupId) is { } committer
                ? await ReconcilePlacementAsync(committer, request, _catalog.State?.Current, plans, stoppingToken).ConfigureAwait(false)
                : BootstrapStep.Waiting;
            await WaitForReconciliationAsync(step, _catalog.Joined?.Current, stoppingToken).ConfigureAwait(false);
        }
    }

    private async Task UpdateLocalMetadataAsync(CancellationToken token)
    {
        await _catalog.SynchronizeAsync(_seedClient, _committers.FindAuthorized(CatalogLogCommand.GroupId) != null, token).ConfigureAwait(false);
        await _catalog.AttachLearnerAsync(_registry, _appliers, token).ConfigureAwait(false);
        if (!_metadataRetired && _catalog.RequiresMetadataRetirement)
            _metadataRetired = await _registry.RetireCatalogGroupAsync(CatalogLogCommand.GroupId, _retireLeadership, token).ConfigureAwait(false);
    }

    private Task WaitForReconciliationAsync(BootstrapStep step, CatalogCheckpoint? mirrored, CancellationToken token)
    {
        if (step == BootstrapStep.Advanced || (mirrored == null && _catalog.Current?.Ranges is not { Revision: > 0 }))
            return _appliers.BootstrapProgress.WaitAsync(step, RetryInterval, _clock, token);

        if (mirrored == null)
            return Task.Delay(RetryInterval, _clock, token);

        var delay = NativeRangeAuthority.HasPendingChanges(mirrored) ? PendingTransferSync : RetryInterval;
        return _catalog.MirrorRefresh.WaitAsync(delay, _clock, token);
    }
}
