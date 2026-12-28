namespace Squirix.Server.ClusterRuntime.Dynamic;

internal enum RangeLeadershipResult
{
    /// <summary>The requested candidate won the election.</summary>
    Elected = 1,

    /// <summary>Another candidate won the election.</summary>
    DifferentWinner = 2,

    /// <summary>The election did not complete within the deadline.</summary>
    TimedOut = 3,

    /// <summary>The transfer request was withdrawn.</summary>
    Withdrawn = 4,
}
