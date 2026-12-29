using System;
using System.Collections.Immutable;
using System.Text.Json.Serialization;

#if SQUIRIX_SERVER
namespace Squirix.Server.Clustering;
#else
namespace Squirix.Clustering;
#endif

/// <summary>A committed group assignment with optional local and sampled evidence. Metadata is separate from the data groups.</summary>
public sealed class ReplicaGroup
{
    [JsonConstructor]
    internal ReplicaGroup()
    {
    }

    /// <summary>Gets the persistent identity of the source cluster.</summary>
    [JsonInclude]
    public Guid ClusterId { get; internal init; }

    /// <summary>Gets the catalog revision at which this assignment was read.</summary>
    [JsonInclude]
    public ulong CatalogRevision { get; internal init; }

    /// <summary>Gets the placement policy revision at the same checkpoint.</summary>
    [JsonInclude]
    public ulong PolicyRevision { get; internal init; }

    /// <summary>Gets the data group identifier, or null for metadata.</summary>
    [JsonInclude]
    public Guid? GroupId { get; internal init; }

    /// <summary>Gets the committed voting configuration index known to the catalog, if available.</summary>
    [JsonInclude]
    public ulong? VotingConfigurationIndex { get; internal init; }

    /// <summary>Gets the voter identities in the catalog, including both sets during a published joint metadata configuration.</summary>
    [JsonInclude]
    public ImmutableArray<string> VoterIds { get; internal init; }

    /// <summary>Gets the ID of the pending learner outside the voter set, or null.</summary>
    [JsonInclude]
    public string? LearnerId { get; internal init; }

    /// <summary>Gets a value indicating whether the group is draining.</summary>
    [JsonInclude]
    public bool IsDraining { get; internal init; }

    /// <summary>Gets the local replica sample, or null when unavailable or inconsistent with the catalog.</summary>
    [JsonInclude]
    public ReplicaObservation? LocalReplica { get; internal init; }

    /// <summary>Gets the most recent consistent data-group sample, or null for metadata or unavailable evidence.</summary>
    [JsonInclude]
    public GroupObservation? Observation { get; internal set; }
}
