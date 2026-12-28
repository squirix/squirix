using System;
using System.Collections.Immutable;

namespace Squirix.Server.Clustering;

/// <summary>A committed group assignment with optional local evidence. Metadata is separate from the data groups.</summary>
public sealed class ReplicaGroup
{
    internal ReplicaGroup()
    {
    }

    /// <summary>Gets the data group identifier, or null for metadata.</summary>
    public Guid? GroupId { get; internal init; }

    /// <summary>Gets the committed voting configuration index known to the catalog, if available.</summary>
    public ulong? VotingConfigurationIndex { get; internal init; }

    /// <summary>Gets the voter identities in the catalog, including both sets during a published joint metadata configuration.</summary>
    public ImmutableArray<string> VoterIds { get; internal init; }

    /// <summary>Gets the ID of the pending learner outside the voter set, or null.</summary>
    public string? LearnerId { get; internal init; }

    /// <summary>Gets a value indicating whether the group is draining.</summary>
    public bool IsDraining { get; internal init; }

    /// <summary>Gets the local replica sample, or null when unavailable or inconsistent with the catalog.</summary>
    public ReplicaObservation? LocalReplica { get; internal init; }
}
