using System;

namespace Squirix.Server.Node.Services;

internal sealed record RangeDemandWindow(
    RangeSamplingPolicy Policy, long Sequence, long Started, long Ended, bool Complete, RangeDemand[] Rows)
{
    internal RangeConfidence Confidence(RangeDemand? row, TimeProvider clock, long now)
    {
        return row switch
        {
            _ when !Complete || !Policy.Valid || Sequence <= 0 || Ended <= Started || now < Ended => RangeConfidence.Missing,
            _ when clock.GetElapsedTime(Ended, now) > RangeSamplingPolicy.MaximumAge => RangeConfidence.Stale,
            null => RangeConfidence.Idle,
            { Completed: 0 } when row.Refusals > 0 || row.Failures > 0 || row.Ambiguous > 0 => RangeConfidence.Sparse,
            { Completed: 0 } => RangeConfidence.Idle,
            _ when row.Completed >= RangeSamplingPolicy.MinimumRequests => RangeConfidence.Ready,
            _ => RangeConfidence.Sparse,
        };
    }
}
