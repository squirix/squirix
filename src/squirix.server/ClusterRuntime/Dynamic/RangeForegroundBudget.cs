namespace Squirix.Server.ClusterRuntime.Dynamic;

/// <summary>Operator-pinned disk write envelope and equal-load foreground control. Never learned from a slow window.</summary>
/// <param name="DiskBytesPerSecond">Disk write capacity in bytes per second.</param>
/// <param name="ReservedDiskBytesPerSecond">Write capacity reserved for other workloads.</param>
/// <param name="ControlP99Ticks">Control p99 latency in ticks.</param>
/// <param name="ControlRequestsPerSecond">Control request rate.</param>
internal sealed record RangeForegroundBudget(long DiskBytesPerSecond, long ReservedDiskBytesPerSecond, long ControlP99Ticks, long ControlRequestsPerSecond)
{
    internal bool Valid =>
        DiskBytesPerSecond > 0 && ReservedDiskBytesPerSecond >= 0 && ReservedDiskBytesPerSecond < DiskBytesPerSecond && ControlP99Ticks > 0 && ControlRequestsPerSecond > 0;
}
