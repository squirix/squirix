using System;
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
    private readonly string _localNodeId;

    internal CatalogHostState(string directory, GenesisManifest manifest, string localNodeId)
    {
        _genesisStore = new CatalogGenesisStore(directory);
        _checkpointStore = new CatalogCheckpointStore(directory);
        _manifest = manifest;
        _localNodeId = localNodeId;
    }

    internal CatalogGenesisFile? Genesis { get; private set; }

    internal CatalogReplicaState? State { get; private set; }

    internal bool? AuthorizesPeer(string nodeId) =>
        string.Equals(nodeId, _localNodeId, StringComparison.Ordinal) ? false : State?.Current?.Membership?.Contains(nodeId);

    internal async Task AuthorizeAsync(CancellationToken cancellationToken) =>
        Genesis = await _genesisStore.AuthorizeAsync(_localNodeId, _manifest, cancellationToken).ConfigureAwait(false);

    internal Task<CatalogGroupProof?> ObserveGroupAsync(Guid groupId, IFollowerLog log, ulong electedTerm, CancellationToken cancellationToken) =>
        _checkpointStore.ObserveReadyGroupAsync(groupId, log, electedTerm, cancellationToken);

    internal async Task AttachAsync(ReplicaGroupRegistry registry, ReplicaGroupAppliers appliers, CancellationToken cancellationToken)
    {
        if (Genesis is not { } genesis || !registry.TryGetLog(CatalogLogCommand.GroupId, out var log))
            throw new InvalidOperationException("Catalog startup requires authorized metadata storage.");

        var state = new CatalogReplicaState(_checkpointStore, genesis, log);
        await state.RecoverAsync(cancellationToken).ConfigureAwait(false);
        log.Idempotency.MarkOutcomesRebuilt();
        appliers.For(CatalogLogCommand.GroupId).Catalog = state;
        State = state;
    }
}
