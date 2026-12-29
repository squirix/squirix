using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.ClusterRuntime.Transport;
using Squirix.Server.Node.Replication;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Node.Hosting;

/// <summary>Owns the metadata state attached at startup while the data directory is exclusively held.</summary>
internal sealed class CatalogHostState
{
    private readonly CatalogCheckpointStore _checkpointStore;
    private readonly CatalogGenesisStore _genesisStore;
    private readonly bool _initialMetadataVoter;
    private readonly CatalogJoinStore _joinStore;
    private readonly CatalogJoinReceipt? _joined;
    private readonly CatalogCheckpointStore _learnerCheckpointStore;
    private ReplicaGroupAppliers? _appliers;
    private volatile CatalogJoinStatus _localAdmission = CatalogJoinStatus.Accepted;
    private CatalogJoinedReplica? _mirror;
    private CatalogReplicaState? _state;

    internal CatalogHostState(string directory, GenesisManifest manifest, string localNodeId, CatalogJoinReceipt? joined, CatalogLearnerPlan? proposedMetadataLearner = null)
    {
        _genesisStore = new CatalogGenesisStore(directory);
        var ranges = manifest.Version == GenesisManifest.RangeVersion;
        _checkpointStore = new CatalogCheckpointStore(directory, rangeFormat: ranges);
        _learnerCheckpointStore = new CatalogCheckpointStore(directory, CatalogCheckpointStore.LearnerName, ranges);
        _joinStore = new CatalogJoinStore(directory, ranges);
        Manifest = manifest;
        ProposedMetadataLearner = proposedMetadataLearner;
        _joined = joined;
        LocalNodeId = localNodeId;
        _initialMetadataVoter = joined == null && manifest.IsVoter(localNodeId);
        _mirror = joined switch
        {
            not null => new CatalogJoinedReplica(_checkpointStore, joined),
            _ when manifest.IsVoter(localNodeId) => null,
            _ => new CatalogJoinedReplica(_checkpointStore, manifest, manifest.RequireMember(localNodeId)),
        };
    }

    internal CatalogCheckpoint? Current
    {
        get
        {
            var raft = State?.Current;
            var mirrored = Joined?.Current;
            return mirrored != null && (raft == null || mirrored.Revision > raft.Revision) ? mirrored : raft;
        }
    }

    internal CatalogGenesisFile? Genesis { get; private set; }

    internal CatalogJoinedReplica? Joined => Volatile.Read(ref _mirror);

    internal CatalogJoinStatus LocalAdmission => _localAdmission;

    internal Guid LocalIncarnation => _joined?.Admission.Node.Incarnation ?? Manifest.RequireMember(LocalNodeId).Incarnation;

    internal string LocalNodeId { get; }

    internal GenesisManifest Manifest { get; }

    internal ReplicaApplySignal MirrorRefresh { get; } = new();

    internal CatalogLearnerPlan? ProposedMetadataLearner { get; }

    internal AppliedIndexSignal PublishedRevision { get; } = new();

    internal bool RequiresMetadataRetirement => State != null && HasRetiredVotingView;

    /// <summary>Gets the serving view once a restored voter confirms membership for client traffic.</summary>
    internal CatalogCheckpoint? Serving => LocalAdmission == CatalogJoinStatus.Accepted && Current is { Membership: { } members } view && members.Contains(LocalNodeId) ? view : null;

    internal bool SkipsInitialMetadataLog => _initialMetadataVoter && HasRetiredVotingView;

    internal CatalogReplicaState? State => Volatile.Read(ref _state);

    private bool HasRetiredVotingView
    {
        get
        {
            var view = Current;
            return view?.MetadataVoting is { } voting && voting.Voters.Length == Manifest.Voters.Length && !voting.CanVote(LocalNodeId) && !string.Equals(
                CatalogMetadataLearners.Pending(view.MetadataLearners)?.Plan.CandidateNodeId,
                LocalNodeId,
                StringComparison.Ordinal);
        }
    }

    internal ulong? ReadAppliedIndex(string groupId, ulong durable, ulong committed)
    {
        if (string.Equals(groupId, CatalogLogCommand.GroupId, StringComparison.Ordinal))
            return durable;

        var applied = _appliers?.ReadRangeProgress(groupId);
        return applied >= durable && applied <= committed ? applied : null;
    }

    internal async Task AttachAsync(ReplicaGroupRegistry registry, ReplicaGroupAppliers appliers, CancellationToken cancellationToken)
    {
        _appliers = appliers;
        if (SkipsInitialMetadataLog)
            return;

        if (!_initialMetadataVoter)
        {
            await AttachLearnerAsync(registry, appliers, cancellationToken).ConfigureAwait(false);
            return;
        }

        if (!registry.TryGetLog(CatalogLogCommand.GroupId, out var log))
            throw new InvalidOperationException("Catalog startup requires authorized metadata storage.");

        await AttachAsync(_checkpointStore, log, appliers, cancellationToken).ConfigureAwait(false);
    }

    internal Task AttachLearnerAsync(ReplicaGroupRegistry registry, ReplicaGroupAppliers appliers, CancellationToken token)
    {
        var current = Joined?.Current;
        var candidate = current == null ? null : CatalogMetadataLearners.Pending(current.MetadataLearners)?.Plan.CandidateNodeId;
        var needed = current != null && (current.MetadataVoting?.CanVote(LocalNodeId) == true || string.Equals(candidate, LocalNodeId, StringComparison.Ordinal));
        return State == null && needed
            ? registry.AddCatalogGroupAsync(null, token, (current!, (log, stopping) => AttachAsync(_learnerCheckpointStore, log, appliers, stopping)))
            : Task.CompletedTask;
    }

    internal async Task AuthorizeAsync(CancellationToken cancellationToken)
    {
        if (_joined == null)
            Genesis = await _genesisStore.AuthorizeAsync(LocalNodeId, Manifest, cancellationToken).ConfigureAwait(false);
        else
            await ConfirmJoinIdentityAsync(cancellationToken).ConfigureAwait(false);

        if (Joined is { } joined)
        {
            await joined.RestoreAsync(cancellationToken).ConfigureAwait(false);
        }
        else
        {
            var retained = CreateRetirementMirror();
            await retained.RestoreAsync(cancellationToken).ConfigureAwait(false);
            if (retained.Current != null)
                Volatile.Write(ref _mirror, retained);
        }

        if (Joined?.Current != null)
            _localAdmission = CatalogJoinStatus.Unavailable;
    }

    internal bool? AuthorizesPeer(string nodeId)
    {
        var members = Current?.Membership;
        if (LocalAdmission == CatalogJoinStatus.Rejected || members?.IsRetired(LocalNodeId) == true)
            return false;

        return string.Equals(nodeId, LocalNodeId, StringComparison.Ordinal) ? false : members?.Contains(nodeId);
    }

    internal bool IsMetadataVoter(string nodeId) => Current?.MetadataVoting?.CanVote(nodeId) ?? Manifest.IsVoter(nodeId);

    internal Task<CatalogGroupProof?> ObserveGroupAsync(Guid groupId, IFollowerLog log, ulong electedTerm, CancellationToken cancellationToken) =>
        (State != null && !_initialMetadataVoter ? _learnerCheckpointStore : _checkpointStore).ObserveReadyGroupAsync(groupId, log, electedTerm, cancellationToken);

    internal async Task SynchronizeAsync(CatalogSeedClient seed, bool leader, CancellationToken token)
    {
        var view = Current;
        var removal = view == null ? null : CatalogMetadataLearners.Pending(view.MetadataLearners)?.Plan.ReplacedNodeId;
        var awaitingRetirement = RequiresMetadataRetirement || string.Equals(removal, LocalNodeId, StringComparison.Ordinal) ||
                                 string.Equals(ProposedMetadataLearner?.ReplacedNodeId, LocalNodeId, StringComparison.Ordinal);
        var replica = Joined;
        if (replica == null && awaitingRetirement && _initialMetadataVoter)
        {
            replica = CreateRetirementMirror();
            await replica.RestoreAsync(token).ConfigureAwait(false);
            Volatile.Write(ref _mirror, replica);
        }

        if (replica != null && (awaitingRetirement || State?.Current?.MetadataVoting?.CanVote(LocalNodeId) != true))
        {
            ObserveAdmission(await replica.SynchronizeAsync(seed, token).ConfigureAwait(false));
            if (replica.Current is { } mirrored)
                PublishedRevision.Notify(mirrored.Revision);
        }
        else if (LocalAdmission != CatalogJoinStatus.Accepted && view?.Membership != null)
        {
            if (leader)
                ObserveAdmission(CatalogJoinStatus.Accepted);
            else
                await VerifyRecoveredVoterAsync(seed, view, token).ConfigureAwait(false);
        }
    }

    private async Task AttachAsync(CatalogCheckpointStore store, IFollowerLog log, ReplicaGroupAppliers appliers, CancellationToken token)
    {
        if (Genesis is not { } genesis)
            throw new InvalidOperationException("Catalog startup requires an authenticated cluster identity.");

        var state = new CatalogReplicaState(store, genesis, log)
        {
            BootstrapProgress = appliers.BootstrapProgress,
            PublishedRevision = PublishedRevision,
        };
        await state.RecoverAsync(token).ConfigureAwait(false);
        if (_initialMetadataVoter && state.Current?.Membership != null)
            _localAdmission = CatalogJoinStatus.Unavailable;
        log.Idempotency.MarkOutcomesRebuilt();
        appliers.AttachCatalog(state);
        Volatile.Write(ref _state, state);
    }

    private async Task ConfirmJoinIdentityAsync(CancellationToken cancellationToken)
    {
        var loaded = await _joinStore.ReadReceiptAsync(cancellationToken).ConfigureAwait(false);
        if (loaded == null || loaded.Admission != _joined!.Admission || !string.Equals(loaded.Digest, _joined.Digest, StringComparison.Ordinal))
            throw new InvalidDataException("Catalog startup requires the originally admitted joining volume.");

        Genesis = new CatalogGenesisFile(LocalNodeId, loaded.Admission.Node.Incarnation, loaded.Manifest, loaded.Digest);
    }

    private CatalogJoinedReplica CreateRetirementMirror() => new(_learnerCheckpointStore, Manifest, Manifest.RequireMember(LocalNodeId));

    private void ObserveAdmission(CatalogJoinStatus status)
    {
        if (status != CatalogJoinStatus.Unavailable)
            _localAdmission = status;
    }

    private async Task VerifyRecoveredVoterAsync(CatalogSeedClient seed, CatalogCheckpoint view, CancellationToken token)
    {
        var local = _joined?.Admission.Node ?? Manifest.RequireMember(LocalNodeId);
        var request = CatalogJoinRequest.ForRange(Manifest.ClusterId, _joined?.Admission.OperationId ?? Guid.Empty, local, Manifest.DataReplicaCount);
        var seeds = new System.Collections.Generic.List<(string NodeId, Uri Address)>();
        foreach (var voter in Manifest.Voters)
        {
            if (!string.Equals(voter.NodeId, LocalNodeId, StringComparison.Ordinal))
                seeds.Add((voter.NodeId, voter.PeerAddress));
        }

        var targets = CatalogJoinedReplica.SynchronizationSeeds(seeds, view, LocalNodeId);
        var reply = await seed.JoinAnyAsync(targets, request, token).ConfigureAwait(false);
        if (reply.Status != CatalogJoinStatus.Accepted || reply.Admission?.Node == local)
            ObserveAdmission(reply.Status);
    }
}
