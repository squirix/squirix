using Squirix.Server.ClusterRuntime.Dynamic;

namespace Squirix.Server.Clustering;

public sealed partial record ResourceBudget
{
    internal ResourceBudget(in RangePlacementResources resources)
        : this(resources.Memory, resources.Disk, resources.Cpu, resources.Network, resources.Flush)
    {
    }

    internal RangePlacementResources Snapshot() => new(MemoryBytes, DiskBytes, CpuTicksPerSecond, NetworkBytesPerSecond, FlushDurationTicks);
}
