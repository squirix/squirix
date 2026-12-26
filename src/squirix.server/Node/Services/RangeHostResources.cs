namespace Squirix.Server.Node.Services;

/// <summary>Local gauges and interval totals. All durations use TimeSpan ticks, missing quantities are -1.</summary>
/// <param name="WindowTicks">Observation duration in ticks.</param>
/// <param name="CpuTicks">Processor time in ticks.</param>
/// <param name="ResidentBytes">Resident size in bytes.</param>
/// <param name="BackedBytes">Size of backed data in bytes.</param>
/// <param name="NetworkBytes">Network traffic in bytes.</param>
/// <param name="DiskBytes">Disk traffic in bytes.</param>
/// <param name="FlushTicks">Flush duration in ticks.</param>
/// <param name="Groups">Observed replica group counters.</param>
/// <param name="Complete">Whether the window has all required samples.</param>
internal sealed record RangeHostResources(
    long WindowTicks,
    long CpuTicks,
    long ResidentBytes,
    long BackedBytes,
    long NetworkBytes,
    long DiskBytes,
    long FlushTicks,
    RangeGroupResources[] Groups,
    bool Complete)
{
    internal static RangeHostResources Missing { get; } = new(-1, -1, -1, -1, -1, -1, -1, [], false);

    internal long CatalogDiskBytes { get; init; } = -1;

    internal long CatalogFlushTicks { get; init; } = -1;

    internal long CatalogNetworkBytes { get; init; } = -1;

    internal long TransferBytes { get; init; } = -1;
}
