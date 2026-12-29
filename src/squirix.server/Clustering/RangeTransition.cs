using System.Threading;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Node.Services;

namespace Squirix.Server.Clustering;

public sealed partial class RangeTransition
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
}
