using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.IO;
using System.Text.Json.Serialization;
using Squirix.Server.Attributes;

namespace Squirix.Server.ClusterRuntime.Dynamic;

/// <summary>Canonical immutable cluster identity shared by the initial metadata voters.</summary>
/// <param name="Version">The genesis record version.</param>
/// <param name="ClusterId">The durable cluster identifier.</param>
/// <param name="Voters">The initial metadata voters.</param>
[Immutable]
internal sealed record GenesisManifest(int Version, Guid ClusterId, ImmutableArray<CatalogNodeIdentity> Voters)
{
    internal const int CurrentVersion = 1;
    internal const int MetadataVoters = 3;
    internal const int RangeVersion = 2;

    [JsonInclude]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
    internal bool EnableLeadershipTransfers { get; init; }

    [JsonInclude]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
    internal ImmutableArray<CatalogNodeIdentity> DataMembers { get; init; }

    [JsonIgnore]
    internal int DataReplicaCount => Voters.Length + (DataMembers.IsDefault ? 0 : DataMembers.Length);

    [JsonInclude]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    internal int? InitialGroups { get; init; }

    [JsonIgnore]
    internal ImmutableArray<CatalogNodeIdentity> Members => DataMembers.IsDefaultOrEmpty ? Voters : Voters.AddRange(DataMembers);

    [JsonInclude]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    internal int? NamespaceCapacity { get; init; }

    [JsonInclude]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    internal RangePlacementBudget? PlacementBudget { get; init; }

    [JsonInclude]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
    internal bool EnablePlacementEvaluations { get; init; }

    /// <summary>Preserves the original quorum and digest of committed three-voter RF5 clusters.</summary>
    /// <param name="durable">The local committed identity, if present.</param>
    /// <returns>The configured manifest with the founding voter set for this volume.</returns>
    internal GenesisManifest ResolveBootstrap(GenesisManifest? durable) =>
        Version == RangeVersion && DataReplicaCount == 5 && Voters.Length == 3 && durable?.Voters.Length != 3
            ? (this with { Voters = Members, DataMembers = default }).Canonicalize()
            : this;

    internal GenesisManifest Canonicalize()
    {
        if (Version is not (CurrentVersion or RangeVersion) || ClusterId == Guid.Empty ||
            (Version == CurrentVersion && (EnablePlacementEvaluations || EnableLeadershipTransfers || PlacementBudget != null || InitialGroups != null || NamespaceCapacity != null)) ||
            (Version == RangeVersion && (PlacementBudget == null || NamespaceCapacity is <= 0 || InitialGroups is < 1 or > 256)))
            throw new InvalidDataException("Cluster genesis version or identity is invalid.");
        if (Voters.IsDefault || (Voters.Length != MetadataVoters && (Version != RangeVersion || Voters.Length != 5)))
            throw new InvalidDataException("Cluster genesis requires three metadata voters or five for RF5.");

        if (DataReplicaCount > TopologyConstraints.MaxReplicaCount)
            throw new InvalidDataException("Cluster genesis supports three through five data replicas.");

        ValidatePlacement();

        ValidateIdentities();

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

    private void ValidateIdentities()
    {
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
    }

    private void ValidatePlacement()
    {
        PlacementBudget?.Validate();
        if (PlacementBudget != null)
        {
            foreach (var host in PlacementBudget.Hosts)
            {
                if (host.EnrolledAt != 0 || host.UpdatedAt != 0)
                    throw new InvalidDataException("A genesis host cannot claim a later placement decision.");
            }
        }

        if (PlacementBudget != null && PlacementBudget.ReplicaCount != DataReplicaCount)
            throw new InvalidDataException("Genesis data members do not match the placement replication factor.");
    }
}
