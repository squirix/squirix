using Squirix.Server.ClusterRuntime.Dynamic;

namespace Squirix.Server.Clustering;

/// <summary>Resource envelope for a founding host or one replica.</summary>
public sealed class GenesisResources
{
    /// <summary>Gets CPU time in 100 ns ticks per second.</summary>
    public required long CpuTicksPerSecond { get; init; }

    /// <summary>Gets disk space in bytes.</summary>
    public required long DiskBytes { get; init; }

    /// <summary>Gets peak flush duration in 100 ns ticks.</summary>
    public required long FlushDurationTicks { get; init; }

    /// <summary>Gets memory in bytes.</summary>
    public required long MemoryBytes { get; init; }

    /// <summary>Gets network throughput in bytes per second.</summary>
    public required long NetworkBytesPerSecond { get; init; }

    internal RangePlacementResources Snapshot() => new(MemoryBytes, DiskBytes, CpuTicksPerSecond, NetworkBytesPerSecond, FlushDurationTicks);
}
