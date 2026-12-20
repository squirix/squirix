using System;

namespace Squirix.Server.Runtime.Contracts;

internal enum RangeClientOutcome
{
    Success,
    Refused,
    Ambiguous,
    LocalGrant,
    Capacity,
    Failed,
}

/// <summary>Completed local client attempts. No raw key, cache name, value or operation ID crosses this boundary.</summary>
internal interface IRangeDemandMeter
{
    void Client(Guid group, Guid range, ulong hash, bool write, long bytes, long latencyTicks, long queueTicks, RangeClientOutcome outcome);
}
