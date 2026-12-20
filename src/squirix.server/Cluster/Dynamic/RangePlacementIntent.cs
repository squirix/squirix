using System;
using Squirix.Transport.Wire;

namespace Squirix.Server.Cluster.Dynamic;

internal enum RangePlacementKind
{
    Leader = 1,
    Replica,
    Transfer,
    SplitAndMove,
    Merge,
    Colocate,
}

internal readonly record struct RangePlacementExecution(bool Leader, bool Replica, bool Transfer, bool Split, bool Merge)
{
    internal bool Allows(RangePlacementKind kind) => kind switch
    {
        RangePlacementKind.Leader => Leader,
        RangePlacementKind.Replica => Replica,
        RangePlacementKind.Transfer => Transfer,
        RangePlacementKind.SplitAndMove => Split && Transfer,
        RangePlacementKind.Merge => Merge,
        RangePlacementKind.Colocate => Merge && Transfer,
        _ => false,
    };
}

/// <summary>One advisory plan. The normal election, membership and handoff protocols retain all authority.</summary>
internal sealed record RangePlacementIntent(
    Guid Id, ulong PolicyRevision, ulong MapRevision, RangePlacementKind Kind, Guid Group, Guid Range,
    string Target, ulong Boundary, Guid Neighbor, string SourceNode,
    int Before, int Peak, int Settled, long Milliseconds, long ReplicatedBytes, int CooldownSeconds, ulong LeaderTerm = 0)
{
    internal bool HasShape()
    {
        if (Id == Guid.Empty || PolicyRevision == 0 || MapRevision == 0 || Group == Guid.Empty ||
            (Range == Guid.Empty && Kind is not (RangePlacementKind.Leader or RangePlacementKind.Replica)) ||
            Target is not { Length: <= 128 } || SourceNode is not { Length: <= 128 } ||
            Before < 0 || Peak < 0 || Settled < 0 || Milliseconds < 0 || ReplicatedBytes < 0 ||
            CooldownSeconds is < 1 or > 86400 || (Kind == RangePlacementKind.SplitAndMove) != (Boundary != 0) ||
            (Kind is RangePlacementKind.Merge or RangePlacementKind.Colocate) != (Neighbor != Guid.Empty) ||
            (Neighbor != Guid.Empty && Neighbor == Range))
            return false;

        return Kind switch
        {
            RangePlacementKind.Leader => LeaderTerm != 0 && SourceNode.Length > 0 && Target.Length > 0 && Target != SourceNode,
            RangePlacementKind.Replica => SourceNode.Length > 0 && Target.Length > 0 && Target != SourceNode,
            RangePlacementKind.Merge => Target.Length == 0 || (Guid.TryParseExact(Target, "N", out var owner) && owner == Group),
            RangePlacementKind.Transfer or RangePlacementKind.SplitAndMove or RangePlacementKind.Colocate =>
                Guid.TryParseExact(Target, "N", out var target) && target != Guid.Empty && target != Group,
            _ => false,
        };
    }

    internal bool Eligible(CatalogCheckpoint state)
    {
        if (state.Ranges is not { Metadata.Budget: { } budget } ranges || ranges.Revision != MapRevision ||
            ranges.Metadata.Policy is not { Paused: false, ObserveOnly: false } policy ||
            policy.Revision != PolicyRevision || !policy.Execution.Allows(Kind) || !Ready(state, Group) ||
            !budget.FitsExisting(state) ||
            !RangeRouteMap.TryCreate(state.ClusterId, MapRevision, ranges.Routes.AsSpan(), out var map))
            return false;

        for (int i = 0; i < map.Count; i++)
        {
            var route = map[i];
            if ((Range != Guid.Empty && route.Id != Range) || route.Owner != Group)
                continue;

            // Recheck the committed envelopes before occupying the single pending slot.
            // Closing a pending operation does not pass through admission again.
            if (Kind == RangePlacementKind.Replica)
                return budget.AllowsLearner(state, new CatalogLearnerPlan(Id, Group, Target, SourceNode));

            if (Kind == RangePlacementKind.Leader)
            {
                var source = state.Groups!.FindPlacement(Group)!;
                // FitsExisting checks eligibility and incarnation for every current voter.
                return source.EffectiveVoters.AsSpan().Contains(SourceNode) && source.EffectiveVoters.AsSpan().Contains(Target);
            }

            if (route.Epoch == ulong.MaxValue ||
                (Kind is RangePlacementKind.SplitAndMove or RangePlacementKind.Colocate && route.Epoch == ulong.MaxValue - 1) ||
                (Kind == RangePlacementKind.SplitAndMove && (Boundary <= route.Start || Boundary >= route.End ||
                    map.Count >= RangeCatalogPolicy.MaximumObservedRanges)))
                return false;

            var target = Kind == RangePlacementKind.Merge ? Group : Guid.ParseExact(Target, "N");
            if (target != Group && (!Ready(state, target) || !budget.AllowsTransfer(state, Group, target)))
                return false;

            return Neighbor == Guid.Empty ||
                (i > 0 && map[i - 1].Id == Neighbor && map[i - 1].Owner == target && map[i - 1].Epoch != ulong.MaxValue) ||
                (i + 1 < map.Count && map[i + 1].Id == Neighbor && map[i + 1].Owner == target && map[i + 1].Epoch != ulong.MaxValue);
        }

        return false;
    }

    private static bool Ready(CatalogCheckpoint state, Guid group) =>
        RangeDecisionLedger.Configuration(state, group) != 0 && !RangeDecisionLedger.Uses(state, group) &&
        !RangeGroupLifecycle.IsRetired(state, group) && !RangeGroupLifecycle.IsDraining(state, group);
}
