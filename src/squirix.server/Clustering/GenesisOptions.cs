using System;
using System.Collections.Immutable;

namespace Squirix.Server.Clustering;

/// <summary>Immutable inputs for one new dynamic cluster. Reuse the same manifest across the founding hosts.</summary>
public sealed class GenesisOptions
{
    /// <summary>Gets a value indicating whether this new cluster retains manual placement evaluations. All nodes must support this format.</summary>
    /// <remarks>Defaults to false. The cluster retains up to 128 distinct requests within 256 KiB. Full history refuses new identities.</remarks>
    public bool EnablePlacementEvaluations { get; init; }

    /// <summary>Gets a value indicating whether this new cluster supports durable manual leadership transfers. All nodes must support this format.</summary>
    /// <remarks>Defaults to false. The cluster retains up to 128 distinct requests within 256 KiB. Full history refuses new identities.</remarks>
    public bool EnableLeadershipTransfers { get; init; }

    /// <summary>Gets the persistent cluster identifier.</summary>
    public required Guid ClusterId { get; init; }

    /// <summary>Gets the cluster-wide limit of 1 to 256 data groups, including future declarations.</summary>
    public required int MaxDataGroups { get; init; }

    /// <summary>Gets the number of founding groups, subject to capacity admission.</summary>
    /// <remarks>Each founder hosts every initial group. The count must fit every host's replica limit (at most 64), leader allocation and resource budget.</remarks>
    public required int InitialGroupCount { get; init; }

    /// <summary>Gets the minimum number of distinct failure domains per group.</summary>
    public required int MinimumFailureDomains { get; init; }

    /// <summary>Gets the minimum number of replicas that must survive loss of any one failure domain.</summary>
    public required int MinimumSurvivingReplicas { get; init; }

    /// <summary>Gets the optional entry limit per namespace.</summary>
    public int? NamespaceCapacity { get; init; }

    /// <summary>Gets the founding data members, including three metadata voters for RF3 and RF4. All five members vote for RF5.</summary>
    public required ImmutableArray<GenesisMember> Members { get; init; }

    /// <summary>Gets the configured data replication factor, equal to the number of founding members.</summary>
    public required int ReplicaCount { get; init; }
}
