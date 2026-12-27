using System;

namespace Squirix.Server.Node.Services;

internal sealed record RangeDemand(
    Guid Group,
    Guid Range,
    long Reads,
    long Writes,
    long ClientBytes,
    long QueueTicks,
    long Refusals,
    long Failures,
    long Ambiguous,
    long LocalGrantExhaustions,
    long CapacityExhaustions,
    long ReplicaWrites,
    long ReplicaBytes,
    long Expirations,
    long Evictions,
    long TransferBytes,
    long[] Histogram,
    RangeDemandKey[] Keys)
{
    internal long ApplyTicks { get; init; }

    internal RangeLoadBin[] Bins { get; init; } = [];

    internal long Completed => Reads + Writes;

    internal long? P99Ticks => RangeDemandSketch.TryP99(Histogram, out var ticks) ? ticks : null;

    /// <summary>Gets or initializes the elapsed service time in ticks. Replication, client execution and transfer can overlap.</summary>
    internal long ServiceTicks { get; init; }

    internal long TransferTicks { get; init; }
}
