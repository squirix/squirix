using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Transport;

namespace Squirix.Server.Node.Replication;

/// <summary>Stores immutable committed views on a node outside the metadata voter set.</summary>
internal sealed class CatalogJoinedReplica
{
    private readonly CatalogAdmission? _admission;
    private readonly string _digest;
    private readonly GenesisManifest _manifest;
    private readonly CatalogJoinRequest _request;
    private readonly (string NodeId, Uri Address)[] _seeds;
    private readonly CatalogCheckpointStore _store;
    private CatalogCheckpoint? _current;

    internal CatalogJoinedReplica(CatalogCheckpointStore store, CatalogJoinReceipt identity)
        : this(store, identity.Manifest, identity.Admission.Node, identity.Admission, identity.Digest)
    {
    }

    internal CatalogJoinedReplica(CatalogCheckpointStore store, GenesisManifest manifest, CatalogNodeIdentity local)
        : this(store, manifest, local, null, CatalogGenesisStore.ComputeDigest(manifest))
    {
    }

    private CatalogJoinedReplica(CatalogCheckpointStore store, GenesisManifest manifest, CatalogNodeIdentity local, CatalogAdmission? admission, string digest)
    {
        if (store.RangeFormat != (manifest.Version == GenesisManifest.RangeVersion))
            throw new InvalidDataException("The checkpoint format differs from the admitted cluster.");

        _store = store;
        _manifest = manifest;
        _admission = admission;
        _digest = digest;
        var operation = admission?.OperationId ?? Guid.Empty;
        _request = store.RangeFormat
            ? CatalogJoinRequest.ForRange(manifest.ClusterId, operation, local, manifest.DataReplicaCount)
            : new CatalogJoinRequest(manifest.ClusterId, operation, CatalogMembership.AdmissionVersion, local);
        _seeds = new (string NodeId, Uri Address)[manifest.Voters.Length];
        for (var i = 0; i < _seeds.Length; i++)
        {
            var voter = manifest.Voters[i];
            _seeds[i] = (voter.NodeId, voter.PeerAddress);
        }
    }

    internal CatalogCheckpoint? Current => Volatile.Read(ref _current);

    internal static IReadOnlyList<(string NodeId, Uri Address)> SynchronizationSeeds(
        IReadOnlyList<(string NodeId, Uri Address)> genesis,
        CatalogCheckpoint? checkpoint,
        string self)
    {
        if (checkpoint is not { MetadataVoting: { } voting, Membership: { } membership })
            return genesis;

        var seeds = new List<(string NodeId, Uri Address)>(voting.Voters.Length);
        foreach (var nodeId in voting.Voters)
        {
            if (!string.Equals(nodeId, self, StringComparison.Ordinal) && membership.FindNode(nodeId) is { } node)
                seeds.Add((nodeId, node.PeerAddress));
        }

        return seeds;
    }

    internal async Task InstallAsync(CatalogJoinReply reply, CancellationToken token)
    {
        if (reply is not { Status: CatalogJoinStatus.Accepted, Admission: { } admission, Manifest: { } manifest, Checkpoint: { Length: > 0 } bytes } || !reply.Matches(_request) ||
            admission.Node != _request.Node || admission.OperationId != _request.OperationId || (_admission != null && admission != _admission) || !string.Equals(
                _digest,
                CatalogGenesisStore.ComputeDigest(manifest.Canonicalize()),
                StringComparison.Ordinal))
            throw new InvalidDataException("Catalog checkpoint response does not identify the admitted joining volume.");

        var checkpoint = _store.RangeFormat ? CatalogCheckpointStore.DecodeRange(bytes) : CatalogCheckpointStore.Decode(bytes);
        Validate(checkpoint);
        var previous = Current;
        if (checkpoint.Revision <= previous?.Revision)
            return;

        previous?.ValidateSuccessor(checkpoint);
        if (!CanDeferCheckpoint(previous, checkpoint))
            await _store.WriteAsync(checkpoint, token).ConfigureAwait(false);

        Volatile.Write(ref _current, checkpoint);
    }

    internal async Task RestoreAsync(CancellationToken token)
    {
        var checkpoint = await _store.ReadAsync(token).ConfigureAwait(false);
        if (checkpoint != null)
            Validate(checkpoint);

        Volatile.Write(ref _current, checkpoint);
    }

    internal async Task<CatalogJoinStatus> SynchronizeAsync(CatalogSeedClient client, CancellationToken token)
    {
        var checkpoint = Current;
        var seeds = SynchronizationSeeds(_seeds, checkpoint, _request.Node.NodeId);
        var reply = await client.JoinAnyAsync(seeds, _request with { KnownRevision = checkpoint?.Revision ?? 0 }, token).ConfigureAwait(false);
        if (reply is { Status: CatalogJoinStatus.Accepted, Checkpoint.Length: > 0 })
            await InstallAsync(reply, token).ConfigureAwait(false);
        return reply.Status;
    }

    private bool CanDeferCheckpoint(CatalogCheckpoint? previous, CatalogCheckpoint next)
    {
        // A mirror has no local catalog log. It must persist every publication (including partial
        // overlays), membership change and revision gap. After restart it must confirm admission
        // with the catalog leader before serving the retained map.
        if (previous?.Ranges == null || next.Ranges == null || next.Revision != previous.Revision + 1 ||
            next.Ranges.Revision != previous.Ranges.Revision || next.Membership?.Revision != previous.Membership?.Revision ||
            next.MetadataVoting?.Index != previous.MetadataVoting?.Index)
            return false;

        var node = _request.Node.NodeId;
        var voter = next.MetadataVoting?.CanVote(node) ?? _manifest.IsVoter(node);
        return !voter && CatalogLogReplay.CanDefer(next, true);
    }

    private void Validate(CatalogCheckpoint checkpoint)
    {
        if (checkpoint.Membership is not { } membership || checkpoint.ClusterId != _manifest.ClusterId || (_admission == null
                ? membership.FindGenesisAdmission(_request.Node) == null
                : membership.FindReceipt(_request, _request.Node.NodeId) != _admission))
            throw new InvalidDataException("Catalog checkpoint does not retain the durable member identity.");

        _manifest.ValidateMembers(membership);
        RangeGroupAdmission.RequireAgreement(_manifest, checkpoint);
    }
}
