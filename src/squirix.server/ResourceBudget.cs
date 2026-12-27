using Squirix.Server.Cluster.Dynamic;

namespace Squirix.Server;

/// <summary>A resource envelope from the committed placement budget.</summary>
public sealed class ResourceBudget
{
    internal ResourceBudget(in RangePlacementResources resources)
    {
        MemoryBytes = resources.Memory;
        DiskBytes = resources.Disk;
        CpuTicksPerSecond = resources.Cpu;
        NetworkBytesPerSecond = resources.Network;
        FlushDurationTicks = resources.Flush;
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
}
