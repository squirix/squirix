#if SQUIRIX_SERVER
namespace Squirix.Server.Clustering;
#else
namespace Squirix.Clustering;
#endif

/// <summary>A resource envelope for placement admission.</summary>
#if SQUIRIX_SERVER
public sealed partial record ResourceBudget
#else
public sealed record ResourceBudget
#endif
{
    /// <summary>Initializes a new instance of the <see cref="ResourceBudget"/> class for placement admission.</summary>
    /// <param name="memoryBytes">Memory in bytes.</param>
    /// <param name="diskBytes">Disk space in bytes.</param>
    /// <param name="cpuTicksPerSecond">CPU time in 100 ns ticks per second.</param>
    /// <param name="networkBytesPerSecond">Network throughput in bytes per second.</param>
    /// <param name="flushDurationTicks">Flush duration in 100 ns ticks.</param>
    public ResourceBudget(long memoryBytes, long diskBytes, long cpuTicksPerSecond, long networkBytesPerSecond, long flushDurationTicks)
    {
        MemoryBytes = memoryBytes;
        DiskBytes = diskBytes;
        CpuTicksPerSecond = cpuTicksPerSecond;
        NetworkBytesPerSecond = networkBytesPerSecond;
        FlushDurationTicks = flushDurationTicks;
    }

    /// <summary>Gets memory in bytes.</summary>
    public long MemoryBytes { get; init; }

    /// <summary>Gets disk space in bytes.</summary>
    public long DiskBytes { get; init; }

    /// <summary>Gets CPU time in 100 ns ticks per second.</summary>
    public long CpuTicksPerSecond { get; init; }

    /// <summary>Gets network throughput in bytes per second.</summary>
    public long NetworkBytesPerSecond { get; init; }

    /// <summary>Gets flush duration in 100 ns ticks.</summary>
    public long FlushDurationTicks { get; init; }
}
