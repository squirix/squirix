using System;

namespace Squirix.Server.Runtime.Contracts;

/// <summary>Completed local client attempts. No raw key, cache name, value or operation ID crosses this boundary.</summary>
internal interface IRangeDemandMeter
{
    void Client(Guid group, Guid range, ulong hash, bool write, long bytes, (long LatencyTicks, long QueueTicks) timing, RangeClientOutcome outcome);
}
