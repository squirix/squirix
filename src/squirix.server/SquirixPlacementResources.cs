using Squirix.Server.Cluster.Dynamic;

namespace Squirix.Server;

/// <summary>One host capacity, reservation or replica envelope. All rates use the same measurement window.</summary>
public sealed class SquirixPlacementResources
{
    internal SquirixPlacementResources(in RangePlacementResources resources)
    {
        MemoryBytes = resources.Memory;
        DiskBytes = resources.Disk;
        CpuTicksPerSecond = resources.Cpu;
        NetworkBytesPerSecond = resources.Network;
        FlushTicks = resources.Flush;
    }

    /// <summary>Gets or sets memory in bytes.</summary>
    public long MemoryBytes { get; set; }

    /// <summary>Gets or sets disk space in bytes.</summary>
    public long DiskBytes { get; set; }

    /// <summary>Gets or sets CPU time in 100 ns ticks per second, summed across cores.</summary>
    public long CpuTicksPerSecond { get; set; }

    /// <summary>Gets or sets network throughput in bytes per second.</summary>
    public long NetworkBytesPerSecond { get; set; }

    /// <summary>Gets or sets peak flush duration in 100 ns ticks.</summary>
    public long FlushTicks { get; set; }

    internal RangePlacementResources Snapshot() => new(MemoryBytes, DiskBytes, CpuTicksPerSecond, NetworkBytesPerSecond, FlushTicks);
}
