using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Transport;

namespace Squirix.Server.Node.Replication;

/// <summary>Stores immutable committed views on a node outside the metadata voter set.</summary>
internal sealed class CatalogJoinedReplica
{
    private readonly CatalogCheckpointStore _store;
    private readonly CatalogJoinReceipt _identity;
    private readonly CatalogJoinRequest _request;
    private readonly (string NodeId, Uri Address)[] _seeds;
    private CatalogCheckpoint? _current;

    internal CatalogJoinedReplica(CatalogCheckpointStore store, CatalogJoinReceipt identity)
    {
        _store = store;
        _identity = identity;
        _request = new CatalogJoinRequest(identity.Manifest.ClusterId, identity.Admission.OperationId, CatalogMembership.AdmissionVersion, identity.Admission.Node);
        _seeds = new (string NodeId, Uri Address)[identity.Manifest.Voters.Length];
        for (var i = 0; i < _seeds.Length; i++)
        {
            var voter = identity.Manifest.Voters[i];
            _seeds[i] = (voter.NodeId, voter.PeerAddress);
        }
    }

    internal CatalogCheckpoint? Current => Volatile.Read(ref _current);

    internal async Task RestoreAsync(CancellationToken token)
    {
        var checkpoint = await _store.ReadAsync(token).ConfigureAwait(false);
        if (checkpoint != null)
            Validate(checkpoint);

        Volatile.Write(ref _current, checkpoint);
    }

    internal async Task SynchronizeAsync(CatalogSeedClient client, CancellationToken token)
    {
        var reply = await client.JoinAnyAsync(_seeds, _request with { KnownRevision = Current?.Revision ?? 0 }, token).ConfigureAwait(false);
        if (reply is { Status: CatalogJoinStatus.Accepted, Checkpoint.Length: > 0 })
            await InstallAsync(reply, token).ConfigureAwait(false);
    }

    internal async Task InstallAsync(CatalogJoinReply reply, CancellationToken token)
    {
        if (reply is not { Admission: { } admission, Manifest: { } manifest, Checkpoint: { Length: > 0 } bytes } || admission != _identity.Admission ||
            !string.Equals(_identity.Digest, CatalogGenesisStore.ComputeDigest(manifest.Canonicalize()), StringComparison.Ordinal))
            throw new InvalidDataException("Catalog checkpoint response does not identify the admitted joining volume.");

        var checkpoint = CatalogCheckpointStore.Decode(bytes);
        Validate(checkpoint);
        if (checkpoint.Revision <= Current?.Revision)
            return;

        await _store.WriteAsync(checkpoint, token).ConfigureAwait(false);
        Volatile.Write(ref _current, checkpoint);
    }

    private void Validate(CatalogCheckpoint checkpoint)
    {
        if (checkpoint.Membership is not { } membership || checkpoint.ClusterId != _identity.Manifest.ClusterId ||
            membership.FindReceipt(_request, _request.Node.NodeId) != _identity.Admission)
            throw new InvalidDataException("Catalog checkpoint does not retain the durable join receipt.");

        foreach (var entry in membership.Admissions)
        {
            if (entry.OperationId == Guid.Empty && _identity.Manifest.RequireVoter(entry.Node.NodeId) != entry.Node)
                throw new InvalidDataException("Catalog checkpoint changed a genesis voter identity.");
        }
    }
}
