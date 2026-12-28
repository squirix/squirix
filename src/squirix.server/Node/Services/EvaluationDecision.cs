using System;
using Squirix.Server.ClusterRuntime.Dynamic;

namespace Squirix.Server.Node.Services;

internal static class EvaluationDecision
{
    internal static PlacementEvaluation From(
        CatalogCheckpoint state,
        PlacementEvaluation claim,
        RangeAdaptivePlanner.Report report,
        RangeObservation[]? samples,
        TimeProvider clock)
    {
        if (report.Term != claim.Term || report.Revision != claim.Accepted || state.Revision != claim.Accepted)
            return claim with { Result = EvaluationResult.Superseded };
        if (report.Admission is not (null or RangePlacementAdmission.Veto.None))
            return claim with { Result = EvaluationResult.AdmissionVeto };
        if (report.Status != RangePlacementHistory.Result.Accepted || samples is not { Length: > 0 })
        {
            var reason = report.Status switch
            {
                RangePlacementHistory.Result.Cooldown => EvaluationResult.Cooldown,
                RangePlacementHistory.Result.Paused => EvaluationResult.Paused,
                RangePlacementHistory.Result.Pending => EvaluationResult.Busy,
                RangePlacementHistory.Result.Waiting => EvaluationResult.Waiting,
                _ => EvaluationResult.Missing,
            };
            return claim with { Result = reason };
        }

        if (report.Choice == null)
            return claim with { Result = EvaluationResult.NoAction };

        var proposal = RangePlacementWorker.Proposal(state, claim.Term, report);
        return proposal?.Intent?.Intent is { } plan && RangePlacementAdmission.Check(state, plan, samples, clock) == RangePlacementAdmission.Veto.None
            ? claim with { Result = EvaluationResult.Proposed, Plan = plan with { EvaluationId = claim.OperationId } }
            : claim with { Result = EvaluationResult.AdmissionVeto };
    }
}
