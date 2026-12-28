using Squirix.Server.Clustering;

namespace Squirix.Server.Host;

internal sealed record Envelope(long Memory, long Disk, long Cpu, long Network, long Flush)
{
    internal void CopyTo(PlacementResources resources)
    {
        resources.MemoryBytes = Memory;
        resources.DiskBytes = Disk;
        resources.CpuTicksPerSecond = Cpu;
        resources.NetworkBytesPerSecond = Network;
        resources.FlushTicks = Flush;
    }

    internal bool Matches(PlacementResources resources) => Memory == resources.MemoryBytes && Disk == resources.DiskBytes && Cpu == resources.CpuTicksPerSecond &&
                                                                  Network == resources.NetworkBytesPerSecond && Flush == resources.FlushTicks;
}
