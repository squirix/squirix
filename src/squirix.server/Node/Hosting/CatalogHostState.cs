using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Cluster.Transport;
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

    internal string LocalNodeId { get; }

    internal GenesisManifest Manifest { get; }

    internal ReplicaApplySignal MirrorRefresh { get; } = new();

    internal CatalogLearnerPlan? ProposedMetadataLearner { get; }

    internal AppliedIndexSignal PublishedRevision { get; } = new();

    internal bool RequiresMetadataRetirement => State != null && HasRetiredVotingView;

    internal bool SkipsInitialMetadataLog => _initialMetadataVoter && HasRetiredVotingView;

    internal CatalogReplicaState? State => Volatile.Read(ref _state);

    private bool HasRetiredVotingView
    {
        get
        {
            var view = Current;
            return view?.MetadataVoting is { Voters.Length: GenesisManifest.MetadataVoters } voting && !voting.CanVote(LocalNodeId) && !string.Equals(
                CatalogMetadataLearners.Pending(view.MetadataLearners)?.Plan.CandidateNodeId,
                LocalNodeId,
                StringComparison.Ordinal);
        }
    }

    internal async Task AttachAsync(ReplicaGroupRegistry registry, ReplicaGroupAppliers appliers, CancellationToken cancellationToken)
    {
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
    }

    internal bool? AuthorizesPeer(string nodeId) => string.Equals(nodeId, LocalNodeId, StringComparison.Ordinal) ? false : Current?.Membership?.Contains(nodeId);

    internal bool IsMetadataVoter(string nodeId) => Current?.MetadataVoting?.CanVote(nodeId) ?? Manifest.IsVoter(nodeId);

    internal Task<CatalogGroupProof?> ObserveGroupAsync(Guid groupId, IFollowerLog log, ulong electedTerm, CancellationToken cancellationToken) =>
        (State != null && !_initialMetadataVoter ? _learnerCheckpointStore : _checkpointStore).ObserveReadyGroupAsync(groupId, log, electedTerm, cancellationToken);

    internal async Task SynchronizeAsync(CatalogSeedClient seed, CancellationToken token)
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
            await replica.SynchronizeAsync(seed, token).ConfigureAwait(false);
            if (replica.Current is { } mirrored)
                PublishedRevision.Notify(mirrored.Revision);
        }
    }

    private async Task AttachAsync(CatalogCheckpointStore store, IFollowerLog log, ReplicaGroupAppliers appliers, CancellationToken token)
    {
        if (Genesis is not { } genesis)
            throw new InvalidOperationException("Catalog startup requires an authenticated cluster identity.");

        var state = new CatalogReplicaState(store, genesis, log) { PublishedRevision = PublishedRevision };
        await state.RecoverAsync(token).ConfigureAwait(false);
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
}
