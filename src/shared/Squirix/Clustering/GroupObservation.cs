using System;
using System.Collections.Immutable;
using System.Text.Json.Serialization;

#if SQUIRIX_SERVER
namespace Squirix.Server.Clustering;
#else
namespace Squirix.Clustering;
#endif

/// <summary>Recent data-group measurements from a complete placement sampling window. These do not confer leadership.</summary>
public sealed class GroupObservation
{
    [JsonConstructor]
    internal GroupObservation(string leaderId)
    {
        LeaderId = leaderId;
    }

    /// <summary>Gets the earliest end time of the contributing windows, estimated on the reporting node.</summary>
    [JsonInclude]
    public DateTimeOffset ObservedAtUtc { get; internal init; }

    /// <summary>Gets the leader reported by the voters during the sample.</summary>
    [JsonInclude]
    public string LeaderId { get; internal init; }

    /// <summary>Gets the election term reported by the voters.</summary>
    [JsonInclude]
    public ulong Term { get; internal init; }

    /// <summary>Gets the maximum of local backlogs and the replication lag estimated by the leader, in log entries.</summary>
    [JsonInclude]
    public long MaxLagEntries { get; internal init; }

    /// <summary>Gets each follower's local last log index minus its applied index. Entries still in transit are excluded.</summary>
    [JsonInclude]
    public ImmutableDictionary<string, long> FollowerBacklog { get; internal init; } = [];
}
