using System;

namespace Squirix.ProtocolModel.Tests;

/// <summary>Shares only identical reduced election searches within this test process.</summary>
internal static class SmallElectionResults
{
    private static readonly Lazy<ExploreResult> Correct = new(static () => ExploreRunner.Run(ExploreProfile.SmallElection(), BrokenMode.None));
    private static readonly Lazy<ExploreResult> DoubleVote = new(static () => ExploreRunner.Run(ExploreProfile.SmallElection(), BrokenMode.Vote));

    internal static ExploreResult BrokenVote => DoubleVote.Value;

    internal static ExploreResult Sound => Correct.Value;
}
