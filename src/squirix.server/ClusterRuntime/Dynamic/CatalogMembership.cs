using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.Diagnostics.CodeAnalysis;
using System.IO;
using Squirix.Server.Attributes;

namespace Squirix.Server.ClusterRuntime.Dynamic;

/// <summary>The immutable admitted membership of one cluster at a catalog revision.</summary>
[Immutable]
internal sealed class CatalogMembership
{
    internal const int AdmissionVersion = 1;
    private readonly ImmutableHashSet<(string Host, int Port)> _addresses;

    private readonly ImmutableDictionary<string, CatalogAdmission> _byNode;
    private readonly ImmutableDictionary<Guid, CatalogAdmission> _byOperation;
    private readonly ImmutableHashSet<Guid> _incarnations;
    private readonly bool _rangeFormat;
    private readonly int _replicaCount;
    private readonly ImmutableHashSet<string> _retired;

    internal CatalogMembership(Guid clusterId, ulong revision, ImmutableArray<CatalogAdmission> admissions, bool rangeFormat = false, ImmutableArray<CatalogRetirement> retirements = default)
    {
        if (clusterId == Guid.Empty || revision == 0 || admissions.IsDefaultOrEmpty)
            throw new InvalidDataException("Catalog membership requires a committed cluster identity and its voters.");

        var nodeIds = ImmutableDictionary.CreateBuilder<string, CatalogAdmission>(StringComparer.Ordinal);
        var operations = ImmutableDictionary.CreateBuilder<Guid, CatalogAdmission>();
        var incarnations = new HashSet<Guid>();
        var addresses = new HashSet<(string Host, int Port)>();
        var genesisCount = 0;
        foreach (var admission in admissions)
        {
            if (admission.Node == null || admission.Revision == 0 || admission.Revision > revision)
                throw new InvalidDataException("Catalog membership contains an invalid admission.");

            admission.Node.ValidateAddresses(addresses);
            if (!nodeIds.TryAdd(admission.Node.NodeId, admission) || !incarnations.Add(admission.Node.Incarnation))
                throw new InvalidDataException("Catalog membership repeats a node identity or disk incarnation.");

            if (admission.OperationId == Guid.Empty)
                genesisCount++;
            else if (!operations.TryAdd(admission.OperationId, admission))
                throw new InvalidDataException("Catalog membership repeats an admission operation ID.");
        }

        if (genesisCount is < GenesisManifest.MetadataVoters or > TopologyConstraints.MaxReplicaCount)
            throw new InvalidDataException("Catalog membership must retain its initial member identities.");

        ClusterId = clusterId;
        _rangeFormat = rangeFormat;
        _replicaCount = genesisCount;
        Revision = revision;
        Admissions = admissions;
        _byNode = nodeIds.ToImmutable();
        _byOperation = operations.ToImmutable();
        _incarnations = [.. incarnations];
        _addresses = [.. addresses];
        Retirements = retirements.IsDefault ? [] : retirements;
        _retired = CatalogRetirement.Index(this, rangeFormat);
    }

    internal ImmutableArray<CatalogAdmission> Admissions { get; }

    internal Guid ClusterId { get; }

    internal ImmutableArray<CatalogRetirement> Retirements { get; }

    internal ulong Revision { get; }

    internal static CatalogMembership Bootstrap(GenesisManifest manifest, ulong committedIndex)
    {
        var canonical = manifest.Canonicalize();
        var admissions = ImmutableArray.CreateBuilder<CatalogAdmission>(canonical.DataReplicaCount);
        foreach (var voter in canonical.Members)
            admissions.Add(new CatalogAdmission(voter, Guid.Empty, committedIndex));

        return new CatalogMembership(manifest.ClusterId, committedIndex, admissions.MoveToImmutable(), manifest.Version == GenesisManifest.RangeVersion);
    }

    internal (CatalogMembership Membership, CatalogAdmission? Admission) ApplyAdmission(CatalogJoinRequest request, string authenticatedNode, ulong committedIndex)
    {
        if (!IsAuthenticated(request, authenticatedNode))
            return (this, null);

        if (TryFind(request, out var previous))
            return Repeat(previous, request.Node);
        if (committedIndex <= Revision || _incarnations.Contains(request.Node.Incarnation) || !request.Node.TryAddAddresses([.. _addresses]))
            return (this, null);

        var admitted = new CatalogAdmission(request.Node, request.OperationId, committedIndex);
        var updated = new CatalogMembership(ClusterId, committedIndex, Admissions.Add(admitted), _rangeFormat, Retirements);
        return (updated, admitted);
    }

    internal bool Contains(string nodeId) => !IsRetired(nodeId) && WasAdmitted(nodeId);

    internal CatalogAdmission? FindAdmission(string nodeId) => IsRetired(nodeId) ? null : HistoricalAdmission(nodeId);

    internal CatalogAdmission? FindGenesisAdmission(CatalogNodeIdentity node) =>
        !IsRetired(node.NodeId) && _byNode.TryGetValue(node.NodeId, out var entry) && entry.OperationId == Guid.Empty && entry.Node == node ? entry : null;

    internal CatalogNodeIdentity? FindNode(string nodeId) => FindAdmission(nodeId)?.Node;

    internal CatalogAdmission? FindReceipt(CatalogJoinRequest request, string authenticatedNode) =>
        IsAuthenticated(request, authenticatedNode) && TryFind(request, out var admission) && admission.Node == request.Node ? admission : null;

    internal CatalogAdmission? HistoricalAdmission(string nodeId) => _byNode.GetValueOrDefault(nodeId);

    internal bool IsRetired(string nodeId) => _retired.Contains(nodeId);

    internal CatalogMembership Retire(CatalogRemoval removal, ulong revision) =>
        new(ClusterId, revision, Admissions, _rangeFormat, Retirements.Add(new CatalogRetirement(removal, revision)));

    internal void ValidateSuccessor(CatalogMembership next, ulong previousCheckpointRevision)
    {
        if (next.ClusterId != ClusterId || next._rangeFormat != _rangeFormat || next.Revision < Revision)
            throw new InvalidDataException("Catalog membership rolled back or changed clusters.");

        CatalogRetirement.ValidateSuccessor(Retirements, next.Retirements, previousCheckpointRevision);
        foreach (var entry in next.Admissions)
        {
            if (_byNode.TryGetValue(entry.Node.NodeId, out var previous))
            {
                if (entry != previous)
                    throw new InvalidDataException("Catalog membership replaced an admitted identity.");
            }
            else if (entry.OperationId == Guid.Empty || entry.Revision <= previousCheckpointRevision)
            {
                throw new InvalidDataException("Catalog membership introduced an identity without a new committed admission.");
            }
        }

        foreach (var entry in Admissions)
        {
            if (!next.WasAdmitted(entry.Node.NodeId))
                throw new InvalidDataException("Catalog membership lost an admitted identity.");
        }
    }

    internal bool WasAdmitted(string nodeId) => _byNode.ContainsKey(nodeId);

    private bool IsAuthenticated(CatalogJoinRequest request, string authenticatedNode) => request.Matches(ClusterId, _rangeFormat, _replicaCount) &&
                                                                                          request.OperationId != Guid.Empty && request.Node != null && !IsRetired(request.Node.NodeId) &&
                                                                                          !string.IsNullOrEmpty(authenticatedNode) && string.Equals(
                                                                                              request.Node.NodeId,
                                                                                              authenticatedNode,
                                                                                              StringComparison.Ordinal);

    private (CatalogMembership Membership, CatalogAdmission? Admission) Repeat(CatalogAdmission admission, CatalogNodeIdentity requested) =>
        admission.Node == requested ? (this, admission) : (this, null);

    private bool TryFind(CatalogJoinRequest request, [NotNullWhen(true)] out CatalogAdmission? admission) =>
        _byOperation.TryGetValue(request.OperationId, out admission) || _byNode.TryGetValue(request.Node.NodeId, out admission);
}
