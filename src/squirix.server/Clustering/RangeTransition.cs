using System;
using System.Collections.Immutable;
using System.Threading;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Node.Services;

namespace Squirix.Server.Clustering;

/// <summary>A recorded handoff attempt. Successors describe intended geometry until publication.</summary>
public sealed class RangeTransition
{
    internal RangeTransition(RangeDecision item, CancellationToken token)
    {
        PlanId = item.Change.Plan;
        AttemptId = item.Change.Attempt;
        ReservationRevision = item.Reservation;
        DecisionRevision = item.Decision == 0 ? null : item.Decision;
        PublicationRevision = item.Published == 0 ? null : item.Published;
        IsPartial = item.Change.Through != null;
        Parents = ClusterTopologyReader.ReadRanges(item.Change.Parents, token);
        Successors = ClusterTopologyReader.ReadRanges(item.Change.Successors, token);
        Stage = item switch
        {
            { Aborted: true } => RangeTransitionStage.Aborted,
            { Published: > 0 } => RangeTransitionStage.Published,
            { Decision: > 0 } => RangeTransitionStage.Committed,
            _ => RangeTransitionStage.AwaitingDecision,
        };
    }

    /// <summary>Gets the plan identifier.</summary>
    public Guid PlanId { get; }

    /// <summary>Gets the individual attempt identifier.</summary>
    public Guid AttemptId { get; }

    /// <summary>Gets the reservation revision.</summary>
    public ulong ReservationRevision { get; }

    /// <summary>Gets the decision revision, if decided.</summary>
    public ulong? DecisionRevision { get; }

    /// <summary>Gets the publication revision, if published.</summary>
    public ulong? PublicationRevision { get; }

    /// <summary>Gets a value indicating whether this batch transfers only a prefix.</summary>
    public bool IsPartial { get; }

    /// <summary>Gets the original intervals.</summary>
    public ImmutableArray<KeyRange> Parents { get; }

    /// <summary>Gets the proposed successor intervals.</summary>
    public ImmutableArray<KeyRange> Successors { get; }

    /// <summary>Gets the last recorded stage.</summary>
    public RangeTransitionStage Stage { get; }
}
