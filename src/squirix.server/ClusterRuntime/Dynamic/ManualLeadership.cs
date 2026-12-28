using System;

namespace Squirix.Server.ClusterRuntime.Dynamic;

internal sealed record ManualLeadership(Guid OperationId, Guid SourceIncarnation, Guid TargetIncarnation, ulong Configuration)
{
    internal bool Valid(RangePlacementIntent plan) => plan.Kind == RangePlacementKind.Leader && plan.LeaderTerm != ulong.MaxValue &&
        OperationId != Guid.Empty && SourceIncarnation != Guid.Empty && TargetIncarnation != Guid.Empty && Configuration != 0 &&
        SourceIncarnation != TargetIncarnation && plan.Range == Guid.Empty && plan.CooldownSeconds == 30;

    internal bool Current(CatalogCheckpoint state, RangePlacementIntent plan) =>
        state.Membership?.FindNode(plan.SourceNode)?.Incarnation == SourceIncarnation &&
        state.Membership.FindNode(plan.Target)?.Incarnation == TargetIncarnation &&
        RangeDecisionLedger.Configuration(state, plan.Group) == Configuration;
}
