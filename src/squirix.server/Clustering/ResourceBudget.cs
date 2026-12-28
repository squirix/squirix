using Squirix.Server.ClusterRuntime.Dynamic;

namespace Squirix.Server.Clustering;

/// <summary>A resource envelope for placement admission.</summary>
public sealed class ResourceBudget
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

    internal ResourceBudget(in RangePlacementResources resources)
        : this(resources.Memory, resources.Disk, resources.Cpu, resources.Network, resources.Flush)
    {
    }

    /// <summary>Gets memory in bytes.</summary>
    public long MemoryBytes { get; }

    /// <summary>Gets disk space in bytes.</summary>
    public long DiskBytes { get; }

    /// <summary>Gets CPU time in 100 ns ticks per second.</summary>
    public long CpuTicksPerSecond { get; }

    /// <summary>Gets network throughput in bytes per second.</summary>
    public long NetworkBytesPerSecond { get; }

    /// <summary>Gets flush duration in 100 ns ticks.</summary>
    public long FlushDurationTicks { get; }

    internal RangePlacementResources Snapshot() => new(MemoryBytes, DiskBytes, CpuTicksPerSecond, NetworkBytesPerSecond, FlushDurationTicks);
}
