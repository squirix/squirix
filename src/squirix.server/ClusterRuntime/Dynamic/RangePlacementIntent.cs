using System;
using System.Text.Json.Serialization;
using Squirix.Transport.Wire;

namespace Squirix.Server.ClusterRuntime.Dynamic;

/// <summary>One advisory plan. The normal election, membership and handoff protocols retain all authority.</summary>
/// <param name="Id">Operation identity.</param>
/// <param name="PolicyRevision">Policy revision.</param>
/// <param name="MapRevision">Range map revision.</param>
/// <param name="Kind">Placement operation.</param>
/// <param name="Group">Source group.</param>
/// <param name="Range">Affected range.</param>
/// <param name="Target">Destination node or group.</param>
/// <param name="Boundary">Split boundary.</param>
/// <param name="Neighbor">Adjacent range identity.</param>
/// <param name="SourceNode">Originating node.</param>
/// <param name="Before">Initial load estimate.</param>
/// <param name="Peak">Peak load estimate.</param>
/// <param name="Settled">Steady state load estimate.</param>
/// <param name="Milliseconds">Estimated duration in milliseconds.</param>
/// <param name="ReplicatedBytes">Estimated replication volume.</param>
/// <param name="CooldownSeconds">Cooldown interval in seconds.</param>
/// <param name="LeaderTerm">Observed leader term.</param>
internal sealed record RangePlacementIntent(
    Guid Id,
    ulong PolicyRevision,
    ulong MapRevision,
    RangePlacementKind Kind,
    Guid Group,
    Guid Range,
    string Target,
    ulong Boundary,
    Guid Neighbor,
    string SourceNode,
    int Before,
    int Peak,
    int Settled,
    long Milliseconds,
    long ReplicatedBytes,
    int CooldownSeconds,
    ulong LeaderTerm = 0)
{
    [JsonInclude]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    internal ManualLeadership? Manual { get; init; }

    [JsonInclude]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
    internal Guid EvaluationId { get; init; }

    internal CatalogOperation Operation => Manual == null ? CatalogOperation.PlacementIntent : CatalogOperation.TransferLeadership;

    internal bool Eligible(CatalogCheckpoint state)
    {
        if (state.Ranges is not { Metadata.Budget: { } budget } ranges || ranges.Revision != MapRevision ||
            ranges.Metadata.Policy is not { Paused: false, ObserveOnly: false } policy || policy.Revision != PolicyRevision || !policy.Execution.Allows(Kind) ||
            !Ready(state, Group) || !budget.FitsExisting(state) || !RangeRouteMap.TryCreate(state.ClusterId, MapRevision, ranges.Routes.AsSpan(), out var map))
            return false;

        for (var i = 0; i < map.Count; i++)
        {
            var route = map[i];
            if ((Range != Guid.Empty && route.Id != Range) || route.Owner != Group)
                continue;

            return AllowsRoute(state, budget, map, i);
        }

        return false;
    }

    internal bool HasShape()
    {
        return !(Id == Guid.Empty || PolicyRevision == 0 || MapRevision == 0 || Group == Guid.Empty ||
                 (Range == Guid.Empty && Kind is not (RangePlacementKind.Leader or RangePlacementKind.Replica)) || Target is not { Length: <= 128 } ||
                 SourceNode is not { Length: <= 128 } || Before < 0 || Peak < 0 || Settled < 0 || Milliseconds < 0 || ReplicatedBytes < 0 || CooldownSeconds is < 1 or > 86400 ||
                 Kind == RangePlacementKind.SplitAndMove != (Boundary != 0) || Kind is RangePlacementKind.Merge or RangePlacementKind.Colocate != (Neighbor != Guid.Empty) ||
                 (Neighbor != Guid.Empty && Neighbor == Range)) && HasValidTarget() && Manual?.Valid(this) != false;
    }

    private static bool Ready(CatalogCheckpoint state, Guid group) => RangeDecisionLedger.Configuration(state, group) != 0 && !RangeDecisionLedger.Uses(state, group) &&
                                                                      !RangeGroupLifecycle.IsRetired(state, group) && !RangeGroupLifecycle.IsDraining(state, group);

    private bool AllowsRoute(CatalogCheckpoint state, RangePlacementBudget budget, RangeRouteMap map, int i)
    {
        var route = map[i];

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

        if (route.Epoch == ulong.MaxValue || (Kind is RangePlacementKind.SplitAndMove or RangePlacementKind.Colocate && route.Epoch == ulong.MaxValue - 1) ||
            (Kind == RangePlacementKind.SplitAndMove && (Boundary <= route.Start || Boundary >= route.End || map.Count >= RangeCatalogPolicy.MaximumObservedRanges)))
            return false;

        var target = Kind == RangePlacementKind.Merge ? Group : Guid.ParseExact(Target, "N");
        return (target == Group || (Ready(state, target) && budget.AllowsTransfer(state, Group, target))) && MatchesNeighbor(map, i, target);
    }

    private bool HasValidTarget()
    {
        return Kind switch
        {
            RangePlacementKind.Leader => LeaderTerm != 0 && SourceNode.Length > 0 && Target.Length > 0 && !string.Equals(Target, SourceNode, StringComparison.Ordinal),
            RangePlacementKind.Replica => SourceNode.Length > 0 && Target.Length > 0 && !string.Equals(Target, SourceNode, StringComparison.Ordinal),
            RangePlacementKind.Merge => Target.Length == 0 || (Guid.TryParseExact(Target, "N", out var owner) && owner == Group),
            RangePlacementKind.Transfer or RangePlacementKind.SplitAndMove or RangePlacementKind.Colocate => Guid.TryParseExact(Target, "N", out var target) &&
                                                                                                             target != Guid.Empty && target != Group,
            _ => false,
        };
    }

    private bool MatchesNeighbor(RangeRouteMap map, int i, Guid target) => Neighbor == Guid.Empty ||
                                                                           (i > 0 && map[i - 1].Id == Neighbor && map[i - 1].Owner == target &&
                                                                            map[i - 1].Epoch != ulong.MaxValue) || (i + 1 < map.Count && map[i + 1].Id == Neighbor &&
                                                                                                                    map[i + 1].Owner == target &&
                                                                                                                    map[i + 1].Epoch != ulong.MaxValue);
}
