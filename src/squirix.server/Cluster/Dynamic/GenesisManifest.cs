using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.IO;
using System.Text.Json.Serialization;
using Squirix.Server.Attributes;

namespace Squirix.Server.Cluster.Dynamic;

/// <summary>Canonical immutable cluster identity shared by the initial metadata voters.</summary>
/// <param name="Version">The genesis record version.</param>
/// <param name="ClusterId">The durable cluster identifier.</param>
/// <param name="Voters">The initial metadata voters.</param>
[Immutable]
internal sealed record GenesisManifest(int Version, Guid ClusterId, ImmutableArray<CatalogNodeIdentity> Voters)
{
    internal const int CurrentVersion = 1;
    internal const int MetadataVoters = 3;

    [JsonInclude]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
    internal ImmutableArray<CatalogNodeIdentity> DataMembers { get; init; }

    [JsonIgnore]
    internal int DataReplicaCount => Voters.Length + (DataMembers.IsDefault ? 0 : DataMembers.Length);

    [JsonIgnore]
    internal ImmutableArray<CatalogNodeIdentity> Members => DataMembers.IsDefaultOrEmpty ? Voters : Voters.AddRange(DataMembers);

    internal GenesisManifest Canonicalize()
    {
        if (Version != CurrentVersion || ClusterId == Guid.Empty)
            throw new InvalidDataException("Cluster genesis version or identity is invalid.");
        if (Voters.IsDefault || Voters.Length != MetadataVoters)
            throw new InvalidDataException("Cluster genesis requires three metadata voters.");

        if (DataReplicaCount > TopologyConstraints.MaxReplicaCount)
            throw new InvalidDataException("Cluster genesis supports three through five data replicas.");

        var ids = new HashSet<string>(StringComparer.Ordinal);
        var incarnations = new HashSet<Guid>();
        var addresses = new HashSet<(string Host, int Port)>();
        foreach (var voter in Members)
        {
            if (voter == null)
                throw new InvalidDataException("Cluster genesis contains a missing voter.");

            voter.ValidateAddresses(addresses);
            if (!ids.Add(voter.NodeId) || !incarnations.Add(voter.Incarnation))
                throw new InvalidDataException("Cluster genesis repeats a voter identity or disk incarnation.");
        }

        return this with
        {
            Voters = Voters.Sort(static (left, right) => StringComparer.Ordinal.Compare(left.NodeId, right.NodeId)),
            DataMembers = DataMembers.IsDefaultOrEmpty ? default : DataMembers.Sort(static (left, right) => StringComparer.Ordinal.Compare(left.NodeId, right.NodeId)),
        };
    }

    internal bool IsVoter(string nodeId)
    {
        foreach (var voter in Voters)
        {
            if (string.Equals(voter.NodeId, nodeId, StringComparison.Ordinal))
                return true;
        }

        return false;
    }

    internal CatalogNodeIdentity RequireMember(string nodeId)
    {
        foreach (var voter in Members)
        {
            if (string.Equals(voter.NodeId, nodeId, StringComparison.Ordinal))
                return voter;
        }

        throw new InvalidDataException("The local node is absent from the genesis membership.");
    }

    internal void ValidateMembers(CatalogMembership membership)
    {
        if (membership.ClusterId != ClusterId)
            throw new InvalidDataException("Catalog membership belongs to a different cluster.");

        var count = 0;
        foreach (var entry in membership.Admissions)
        {
            if (entry.OperationId != Guid.Empty)
                continue;
            if (RequireMember(entry.Node.NodeId) != entry.Node)
                throw new InvalidDataException("Catalog checkpoint changed a genesis member identity.");

            count++;
        }

        if (count != DataReplicaCount)
            throw new InvalidDataException("Catalog checkpoint omitted a genesis member identity.");
    }
}
