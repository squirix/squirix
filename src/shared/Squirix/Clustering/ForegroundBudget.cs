#if SQUIRIX_SERVER
namespace Squirix.Server.Clustering;
#else
namespace Squirix.Clustering;
#endif

/// <summary>Operator-supplied foreground and disk control measurements.</summary>
public sealed class ForegroundBudget
{
    /// <summary>Gets baseline p99 latency in 100 ns ticks.</summary>
    public required long BaselineP99LatencyTicks { get; init; }

    /// <summary>Gets baseline requests per second.</summary>
    public required long BaselineRequestsPerSecond { get; init; }

    /// <summary>Gets disk write throughput in bytes per second.</summary>
    public required long DiskWriteBytesPerSecond { get; init; }

    /// <summary>Gets disk write throughput reserved for other workloads.</summary>
    public long ReservedDiskWriteBytesPerSecond { get; init; }
}
