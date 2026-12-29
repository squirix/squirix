using Squirix.Server.Clustering;

namespace Squirix.Server.Host;

internal sealed record Envelope(long Memory, long Disk, long Cpu, long Network, long Flush)
{
    internal ResourceBudget ToBudget() => new(Memory, Disk, Cpu, Network, Flush);

    internal bool Matches(ResourceBudget resources) => Memory == resources.MemoryBytes && Disk == resources.DiskBytes && Cpu == resources.CpuTicksPerSecond &&
                                                                  Network == resources.NetworkBytesPerSecond && Flush == resources.FlushDurationTicks;
}
