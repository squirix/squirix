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
    private readonly CatalogJoinStore _joinStore;
    private readonly CatalogJoinReceipt? _joined;

    internal CatalogHostState(string directory, GenesisManifest manifest, string localNodeId, CatalogJoinReceipt? joined)
    {
        _genesisStore = new CatalogGenesisStore(directory);
        _checkpointStore = new CatalogCheckpointStore(directory);
        _joinStore = new CatalogJoinStore(directory);
        Manifest = manifest;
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

    internal CatalogReplicaState? State { get; private set; }

    internal CatalogJoinedReplica? Joined { get; }

    internal string LocalNodeId { get; }
    internal GenesisManifest Manifest { get; }

    internal CatalogCheckpoint? Current => State?.Current ?? Joined?.Current;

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
        _checkpointStore.ObserveReadyGroupAsync(groupId, log, electedTerm, cancellationToken);

    internal async Task AttachAsync(ReplicaGroupRegistry registry, ReplicaGroupAppliers appliers, CancellationToken cancellationToken)
    {
        if (Joined != null)
            return;
        if (Genesis is not { } genesis || !registry.TryGetLog(CatalogLogCommand.GroupId, out var log))
            throw new InvalidOperationException("Catalog startup requires authorized metadata storage.");

        var state = new CatalogReplicaState(_checkpointStore, genesis, log);
        await state.RecoverAsync(cancellationToken).ConfigureAwait(false);
        log.Idempotency.MarkOutcomesRebuilt();
        appliers.For(CatalogLogCommand.GroupId).Catalog = state;
        State = state;
    }

    private async Task ConfirmJoinIdentityAsync(CancellationToken cancellationToken)
    {
        var loaded = await _joinStore.ReadReceiptAsync(cancellationToken).ConfigureAwait(false);
        if (loaded == null || loaded.Admission != _joined!.Admission || !string.Equals(loaded.Digest, _joined.Digest, StringComparison.Ordinal))
            throw new InvalidDataException("Catalog startup requires the originally admitted joining volume.");
    }
}
