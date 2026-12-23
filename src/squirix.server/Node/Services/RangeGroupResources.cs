using System;

namespace Squirix.Server.Node.Services;

/// <summary>NetworkBytes counts replicated AppendEntries payload in both directions. TransferBytes is its handoff subset.</summary>
/// <param name="GroupId">Replica group identifier.</param>
/// <param name="LeaderId">Observed leader, if known.</param>
/// <param name="Term">Observed term.</param>
/// <param name="LagEntries">Replication lag in entries.</param>
/// <param name="LagTicks">Replication lag in ticks.</param>
/// <param name="FlushTicks">Flush duration in ticks.</param>
/// <param name="NetworkBytes">Replicated payload bytes.</param>
/// <param name="DiskBytes">Disk traffic in bytes.</param>
/// <param name="Complete">Whether all required counters were available.</param>
internal readonly record struct RangeGroupResources(
    Guid GroupId,
    string? LeaderId,
    ulong Term,
    long LagEntries,
    long LagTicks,
    long FlushTicks,
    long NetworkBytes,
    long DiskBytes,
    bool Complete)
{
    internal long TransferBytes { get; init; } = -1;
}
