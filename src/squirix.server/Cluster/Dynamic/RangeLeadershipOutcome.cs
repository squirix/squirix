using System;

namespace Squirix.Server.Cluster.Dynamic;

internal enum RangeLeadershipResult
{
    Elected = 1,
    DifferentWinner,
    TimedOut,
    Withdrawn,
}

/// <summary>Historical observation only. A committed result cannot grant a lease or authorize a later request.</summary>
internal sealed record RangeLeadershipOutcome(
    RangeLeadershipResult Result, string Winner, ulong Term, ulong Configuration)
{
    internal bool Matches(RangePlacementIntent intent)
    {
        if (intent.Kind != RangePlacementKind.Leader || string.IsNullOrWhiteSpace(Winner) ||
            Winner.Length > 128 || Configuration == 0 || Term < intent.LeaderTerm)
            return false;

        return Result switch
        {
            RangeLeadershipResult.Elected => Term > intent.LeaderTerm && Winner == intent.Target,
            RangeLeadershipResult.DifferentWinner => Term > intent.LeaderTerm && Winner != intent.Target,
            RangeLeadershipResult.TimedOut or RangeLeadershipResult.Withdrawn =>
                Term == intent.LeaderTerm && Winner == intent.SourceNode,
            _ => false,
        };
    }

    internal bool Current(CatalogCheckpoint state, RangePlacementIntent intent) =>
        Matches(intent) && state.Groups?.FindPlacement(intent.Group) is { } placement &&
        placement.EffectiveVoters.AsSpan().Contains(Winner) &&
        RangeDecisionLedger.Configuration(state, intent.Group) == Configuration;
}
