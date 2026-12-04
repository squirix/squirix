using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Node.Replication;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Node.Hosting;

/// <summary>Owns the metadata state attached at startup while the data directory is exclusively held.</summary>
internal sealed class CatalogHostState
{
    private readonly CatalogGenesisStore _genesisStore;
    private readonly CatalogCheckpointStore _checkpointStore;
    private readonly CatalogCheckpointStore _learnerCheckpointStore;
    private readonly CatalogJoinStore _joinStore;
    private readonly CatalogJoinReceipt? _joined;
    private CatalogReplicaState? _state;

    internal CatalogHostState(
        string directory, GenesisManifest manifest, string localNodeId, CatalogJoinReceipt? joined, CatalogLearnerPlan? proposedMetadataLearner = null)
    {
        _genesisStore = new CatalogGenesisStore(directory);
        _checkpointStore = new CatalogCheckpointStore(directory);
        _learnerCheckpointStore = new CatalogCheckpointStore(directory, "cluster-catalog-learner-checkpoint");
        _joinStore = new CatalogJoinStore(directory);
        Manifest = manifest;
        ProposedMetadataLearner = proposedMetadataLearner;
        _joined = joined;
        LocalNodeId = localNodeId;
        Joined = joined switch
        {
            not null => new CatalogJoinedReplica(_checkpointStore, joined),
            _ when manifest.IsVoter(localNodeId) => null,
            _ => new CatalogJoinedReplica(_checkpointStore, manifest, manifest.RequireMember(localNodeId)),
        };
    }

    internal CatalogGenesisFile? Genesis { get; private set; }

    internal CatalogReplicaState? State => Volatile.Read(ref _state);

    internal CatalogJoinedReplica? Joined { get; }

    internal string LocalNodeId { get; }
    internal GenesisManifest Manifest { get; }
    internal CatalogLearnerPlan? ProposedMetadataLearner { get; }

    internal CatalogCheckpoint? Current
    {
        get
        {
            var raft = State?.Current;
            var mirrored = Joined?.Current;
            return mirrored != null && (raft == null || mirrored.Revision > raft.Revision) ? mirrored : raft;
        }
    }

    internal bool IsMetadataVoter(string nodeId) => Current?.MetadataVoting?.CanVote(nodeId) ?? Manifest.IsVoter(nodeId);

    internal bool? AuthorizesPeer(string nodeId) =>
        string.Equals(nodeId, LocalNodeId, StringComparison.Ordinal) ? false : Current?.Membership?.Contains(nodeId);

    internal async Task AuthorizeAsync(CancellationToken cancellationToken)
    {
        if (_joined == null)
            Genesis = await _genesisStore.AuthorizeAsync(LocalNodeId, Manifest, cancellationToken).ConfigureAwait(false);
        else
            await ConfirmJoinIdentityAsync(cancellationToken).ConfigureAwait(false);

        if (Joined != null)
            await Joined.RestoreAsync(cancellationToken).ConfigureAwait(false);
    }

    internal Task<CatalogGroupProof?> ObserveGroupAsync(Guid groupId, IFollowerLog log, ulong electedTerm, CancellationToken cancellationToken) =>
        (State != null && Joined != null ? _learnerCheckpointStore : _checkpointStore)
            .ObserveReadyGroupAsync(groupId, log, electedTerm, cancellationToken);

    internal async Task AttachAsync(ReplicaGroupRegistry registry, ReplicaGroupAppliers appliers, CancellationToken cancellationToken)
    {
        if (Joined != null)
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

    private async Task AttachAsync(CatalogCheckpointStore store, IFollowerLog log, ReplicaGroupAppliers appliers, CancellationToken token)
    {
        if (Genesis is not { } genesis)
            throw new InvalidOperationException("Catalog startup requires an authenticated cluster identity.");

        var state = new CatalogReplicaState(store, genesis, log);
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
}
