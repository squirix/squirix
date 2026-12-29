using System;
using System.Collections.Immutable;
using System.Text.Json.Serialization;

#if SQUIRIX_SERVER
namespace Squirix.Server.Clustering;
#else
namespace Squirix.Clustering;
#endif

/// <summary>Local log and election evidence at the sample time. Remote leader hints do not confirm authority.</summary>
public sealed class ReplicaObservation
{
    [JsonConstructor]
    internal ReplicaObservation()
    {
    }

    /// <summary>Gets the sample time in UTC.</summary>
    [JsonInclude]
    public DateTimeOffset ObservedAtUtc { get; internal init; }

    /// <summary>Gets the local durable term.</summary>
    [JsonInclude]
    public ulong CurrentTerm { get; internal init; }

    /// <summary>Gets the last durable entry index.</summary>
    [JsonInclude]
    public ulong LastLogIndex { get; internal init; }

    /// <summary>Gets the durable commit index.</summary>
    [JsonInclude]
    public ulong CommitIndex { get; internal init; }

    /// <summary>Gets the last locally applied index.</summary>
    [JsonInclude]
    public ulong LastAppliedIndex { get; internal init; }

    /// <summary>Gets the reporting node ID when it leads with authority and recent quorum contact, otherwise null.</summary>
    [JsonInclude]
    public string? ConfirmedLeaderId { get; internal init; }

    /// <summary>Gets the leader ID from recent follower contact in this term, or null. A hint does not establish authority.</summary>
    [JsonInclude]
    public string? LeaderHintId { get; internal init; }

    /// <summary>Gets the previous voting set, equal to the incoming set in stable configurations.</summary>
    [JsonInclude]
    public ImmutableArray<string> OutgoingVoterIds { get; internal init; }

    /// <summary>Gets the new voting set used for quorum checks.</summary>
    [JsonInclude]
    public ImmutableArray<string> IncomingVoterIds { get; internal init; }

    /// <summary>Gets a value indicating whether recent local leader contacts demonstrate a quorum. False means unknown.</summary>
    public bool HasRecentQuorumContact => ConfirmedLeaderId != null;
}
