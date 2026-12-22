using System;
using System.Collections.Immutable;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Cluster.Transport;
using Squirix.Server.Composition;
using Squirix.Server.Errors;
using Squirix.Server.Node.Hosting;

namespace Squirix.Server.Node.Services;

/// <summary>Reconciles committed membership with local placement and the initial serving slots.</summary>
internal sealed class CatalogBootstrapService : NodeWorkerBase
{
    private static readonly TimeSpan RetryInterval = TimeSpan.FromMilliseconds(200);
    private static readonly TimeSpan PendingTransferSync = TimeSpan.FromMilliseconds(25);
    private readonly CatalogHostState _catalog;
    private readonly ReplicaGroupRegistry _registry;
    private readonly ReplicaGroupAppliers _appliers;
    private readonly ReplicaGroupCommitters _committers;
    private readonly TimeProvider _clock;
    private readonly Action<ServerPeer> _registerPeer;
    private readonly CatalogSeedClient _seedClient;
    private readonly CatalogLearnerProofObserver _learners;
    private readonly Func<string, CancellationToken, Task<bool>> _retireLeadership;
    private bool _metadataRetired;

    internal CatalogBootstrapService(
        CatalogHostState catalog,
        (ReplicaGroupRegistry Registry, ReplicaGroupAppliers Appliers) replication,
        ReplicaGroupCommitters committers,
        Action<ServerPeer> registerPeer,
        TimeProvider clock,
        CatalogSeedClient seedClient,
        CatalogLearnerProofObserver learners)
    {
        _catalog = catalog;
        (_registry, _appliers) = replication;
        _committers = committers;
        _clock = clock;
        _registerPeer = registerPeer;
        _seedClient = seedClient;
        _learners = learners;
        _retireLeadership = committers.RetireAsync;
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

    private static CatalogLogCommand? ExpansionCommand(CatalogLogCommand genesis, CatalogCheckpoint current, int replicaCount)
    {
        var pending = genesis with { GenesisDigest = null };
        return CatalogExpansionPlacement.FindNext(current, replicaCount) switch
        {
            { } plan => pending with { Operation = CatalogOperation.DeclareGroup, Plan = plan },
            null when CatalogExpansionPlacement.FindLearner(current) is { } learner =>
                pending with { Operation = CatalogOperation.AssignLearner, Learner = learner },
            null => null,
        };
    }

    private async Task RunReconciliationAsync(CancellationToken stoppingToken)
    {
        if (_catalog.Genesis is not { } genesis)
            throw new InvalidOperationException("The catalog bootstrap worker requires an authenticated cluster identity.");

        bool ranges = genesis.Manifest.Version == GenesisManifest.RangeVersion;
        var request = new CatalogLogCommand(ranges ? CatalogLogCommand.RangeVersion : CatalogLogCommand.CurrentVersion,
            genesis.Manifest.ClusterId, 0, 0, CatalogOperation.Genesis, genesis.Digest, null, null);
        var plans = ranges ? RangeGroupAdmission.Initial(genesis.Manifest) : CatalogInitialPlacement.CreatePlans(genesis.Manifest);
        var registeredMembership = 0UL;
        while (!stoppingToken.IsCancellationRequested)
        {
            var current = _catalog.Current;
            if (current?.Membership is { } membership && membership.Revision > registeredMembership)
            {
                RegisterAdmittedPeers(membership, _catalog.LocalNodeId);
                registeredMembership = membership.Revision;
            }

            await OpenLocalGroupsAsync(_catalog.LocalNodeId, current, stoppingToken).ConfigureAwait(false);
            await UpdateLocalMetadataAsync(stoppingToken).ConfigureAwait(false);
            if (_committers.FindAuthorized(CatalogLogCommand.GroupId) is { } committer)
                await ReconcilePlacementAsync(committer, request, _catalog.State?.Current, plans, stoppingToken).ConfigureAwait(false);

            await WaitForReconciliationAsync(_catalog.Joined?.Current, stoppingToken).ConfigureAwait(false);
        }
    }

    private async Task UpdateLocalMetadataAsync(CancellationToken token)
    {
        await _catalog.SynchronizeAsync(_seedClient, token).ConfigureAwait(false);
        await _catalog.AttachLearnerAsync(_registry, _appliers, token).ConfigureAwait(false);
        if (!_metadataRetired && _catalog.RequiresMetadataRetirement)
            _metadataRetired = await _registry.RetireCatalogGroupAsync(CatalogLogCommand.GroupId, _retireLeadership, token).ConfigureAwait(false);
    }

    private Task WaitForReconciliationAsync(CatalogCheckpoint? mirrored, CancellationToken token)
    {
        if (mirrored == null)
            return Task.Delay(RetryInterval, _clock, token);

        var delay = mirrored.Transfers.IsEmpty ? RetryInterval : PendingTransferSync;
        return _catalog.MirrorRefresh.WaitAsync(delay, _clock, token);
    }

    private async Task ReconcilePlacementAsync(
        ReplicaGroupCommitter committer, CatalogLogCommand genesis, CatalogCheckpoint? current, ImmutableArray<CatalogGroupPlan> plans, CancellationToken token)
    {
        try
        {
            if (current?.Membership == null)
            {
                _ = await committer.CommitCatalogAsync(genesis, token).ConfigureAwait(false);
                return;
            }

            var command = current.Slots == null && current.Ranges is not { Revision: > 0 }
                ? await NextPlacementAsync(genesis, current, plans, token).ConfigureAwait(false)
                : await MetadataProgressAsync(genesis, current, token).ConfigureAwait(false) ??
                  (current.Ranges == null ? ExpansionCommand(genesis, current, plans.Length) : null) ??
                  await ObserveNewGroupsAsync(genesis, current.Groups, token).ConfigureAwait(false) ??
                  await LearnerProgressAsync(genesis, current.Groups, token).ConfigureAwait(false);
            if (command != null)
                _ = await committer.CommitCatalogAsync(command, token).ConfigureAwait(false);
        }
        catch (ServerCallException exception) when (exception.StatusCode is FrameStatus.Unavailable or FrameStatus.FailedPrecondition)
        {
            // The next pass observes the new elected term.
        }
        catch (SquirixException exception) when (exception.Code is SquirixErrorCode.CommitOutcomeUnknown or SquirixErrorCode.TooManyRequests)
        {
            // The next pass observes the exact applied state or retries the stable operation.
        }
    }

    private async Task<CatalogLogCommand?> NextPlacementAsync(
        CatalogLogCommand genesis, CatalogCheckpoint current, ImmutableArray<CatalogGroupPlan> plans, CancellationToken token)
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
                var ready = await ObserveAsync(plan, token).ConfigureAwait(false);
                return ready == null ? null : pending with { Operation = CatalogOperation.GroupReady, Proof = ready };
            }

            owners.Add(plan.GroupId);
        }

        if (current.Ranges != null)
        {
            var ids = ImmutableArray.CreateBuilder<Guid>(plans.Length);
            for (int i = 0; i < plans.Length; i++)
                ids.Add(RangeGroupAllocation.InitialRangeId(current.ClusterId, i));

            var placement = new RangeCatalogCommand(RangeCatalogAction.Initial, current.Revision,
                Owners: owners.MoveToImmutable(), Ids: ids.MoveToImmutable());
            return pending with { Operation = CatalogOperation.Range, Range = placement };
        }

        return pending with { Operation = CatalogOperation.PublishSlots, InitialOwners = owners.MoveToImmutable() };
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

    private async Task<CatalogLogCommand?> LearnerProgressAsync(CatalogLogCommand genesis, CatalogGroupDirectory? groups, CancellationToken token)
    {
        if (groups == null)
            return null;

        foreach (var placement in groups.Placements)
        {
            if (placement.Learner is { Promotion: null } learner)
            {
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
        }

        return null;
    }

    private async Task<CatalogGroupProof?> ObserveAsync(CatalogGroupPlan plan, CancellationToken token)
    {
        if (!_registry.TryGetLog(plan.StorageId, out var log))
            return null;

        var status = await log.GetStatusAsync(token).ConfigureAwait(false);
        return await _catalog.ObserveGroupAsync(plan.GroupId, log, status.CurrentTerm, token).ConfigureAwait(false);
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

        return _catalog.ProposedMetadataLearner is { } plan && CatalogMetadataLearners.CanAssign(current, plan, _catalog.Manifest)
            ? request with { Operation = CatalogOperation.AssignMetadataLearner, Learner = plan }
            : null;
    }

    private void RegisterAdmittedPeers(CatalogMembership membership, string self)
    {
        foreach (var admission in membership.Admissions)
        {
            var peer = admission.Node;
            if (!string.Equals(peer.NodeId, self, StringComparison.Ordinal))
                _registerPeer(new ServerPeer { NodeId = peer.NodeId, Uri = peer.NativeAddress, InterNodeUri = peer.PeerAddress });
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
}
