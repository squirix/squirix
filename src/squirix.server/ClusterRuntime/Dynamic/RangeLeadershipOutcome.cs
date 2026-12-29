using System;

namespace Squirix.Server.ClusterRuntime.Dynamic;

/// <summary>Historical observation only. A committed result cannot grant a lease or authorize a later request.</summary>
/// <param name="Result">Observed election outcome.</param>
/// <param name="Winner">Observed leader identifier.</param>
/// <param name="Term">Observed election term.</param>
/// <param name="Configuration">Group configuration revision.</param>
internal sealed record RangeLeadershipOutcome(RangeLeadershipResult Result, string Winner, ulong Term, ulong Configuration)
{
    internal bool Current(CatalogCheckpoint state, RangePlacementIntent intent) => Matches(intent) && state.Groups?.FindPlacement(intent.Group) is { } placement &&
                                                                                   placement.EffectiveVoters.AsSpan().Contains(Winner) &&
                                                                                   RangeDecisionLedger.Configuration(state, intent.Group) == Configuration;

    internal bool Matches(RangePlacementIntent intent)
    {
        return intent.Kind == RangePlacementKind.Leader && !string.IsNullOrWhiteSpace(Winner) && Winner.Length <= 128 && Configuration != 0 && Term >= intent.LeaderTerm &&
               MatchesResult(intent);
    }

    private bool MatchesResult(RangePlacementIntent intent) => Result switch
    {
        RangeLeadershipResult.Elected => Term > intent.LeaderTerm && string.Equals(Winner, intent.Target, StringComparison.Ordinal),
        RangeLeadershipResult.DifferentWinner => Term > intent.LeaderTerm && !string.Equals(Winner, intent.Target, StringComparison.Ordinal),
        RangeLeadershipResult.TimedOut or RangeLeadershipResult.Withdrawn => Term == intent.LeaderTerm && string.Equals(Winner, intent.SourceNode, StringComparison.Ordinal),
        _ => false,
    };
}
