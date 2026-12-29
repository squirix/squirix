using System;
using System.Collections.Immutable;
using System.Text.Json.Serialization;

#if SQUIRIX_SERVER
namespace Squirix.Server.Clustering;
#else
namespace Squirix.Clustering;
#endif

/// <summary>A recorded handoff attempt. Successors describe intended geometry until publication.</summary>
public sealed partial class RangeTransition
{
    /// <summary>Gets the plan identifier.</summary>
    [JsonInclude]
    public Guid PlanId { get; internal init; }

    /// <summary>Gets the individual attempt identifier.</summary>
    [JsonInclude]
    public Guid AttemptId { get; internal init; }

    /// <summary>Gets the reservation revision.</summary>
    [JsonInclude]
    public ulong ReservationRevision { get; internal init; }

    /// <summary>Gets the decision revision, if decided.</summary>
    [JsonInclude]
    public ulong? DecisionRevision { get; internal init; }

    /// <summary>Gets the publication revision, if published.</summary>
    [JsonInclude]
    public ulong? PublicationRevision { get; internal init; }

    /// <summary>Gets a value indicating whether this batch transfers only a prefix.</summary>
    [JsonInclude]
    public bool IsPartial { get; internal init; }

    /// <summary>Gets the original intervals.</summary>
    [JsonInclude]
    public ImmutableArray<KeyRange> Parents { get; internal init; }

    /// <summary>Gets the proposed successor intervals.</summary>
    [JsonInclude]
    public ImmutableArray<KeyRange> Successors { get; internal init; }

    /// <summary>Gets the last recorded stage.</summary>
    [JsonInclude]
    public RangeTransitionStage Stage { get; internal init; }
}
