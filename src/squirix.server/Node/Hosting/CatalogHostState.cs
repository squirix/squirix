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
    private readonly GenesisManifest _manifest;
    private readonly CatalogJoinStore _joinStore;
    private readonly CatalogJoinReceipt? _joined;

    internal CatalogHostState(string directory, GenesisManifest manifest, string localNodeId, CatalogJoinReceipt? joined)
    {
        _genesisStore = new CatalogGenesisStore(directory);
        _checkpointStore = new CatalogCheckpointStore(directory);
        _joinStore = new CatalogJoinStore(directory);
        _manifest = manifest;
        _joined = joined;
        LocalNodeId = localNodeId;
        if (joined != null)
            Joined = new CatalogJoinedReplica(_checkpointStore, joined);
    }

    internal CatalogGenesisFile? Genesis { get; private set; }

    internal CatalogReplicaState? State { get; private set; }

    internal CatalogJoinedReplica? Joined { get; }

    internal string LocalNodeId { get; }

    internal CatalogCheckpoint? Current => State?.Current ?? Joined?.Current;

    internal bool IsMetadataVoter(string nodeId)
    {
        foreach (var voter in _manifest.Voters)
        {
            if (string.Equals(voter.NodeId, nodeId, StringComparison.Ordinal))
                return true;
        }

        return false;
    }

    internal bool? AuthorizesPeer(string nodeId) =>
        string.Equals(nodeId, LocalNodeId, StringComparison.Ordinal) ? false : Current?.Membership?.Contains(nodeId);

    internal async Task AuthorizeAsync(CancellationToken cancellationToken)
    {
        if (Joined == null)
        {
            Genesis = await _genesisStore.AuthorizeAsync(LocalNodeId, _manifest, cancellationToken).ConfigureAwait(false);
            return;
        }

        var loaded = await _joinStore.ReadReceiptAsync(cancellationToken).ConfigureAwait(false);
        if (loaded == null || loaded.Admission != _joined!.Admission || !string.Equals(loaded.Digest, _joined.Digest, StringComparison.Ordinal))
            throw new InvalidDataException("Catalog startup requires the originally admitted joining volume.");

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
}
