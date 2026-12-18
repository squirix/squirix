namespace Squirix.Server.Acorin;

/// <summary>Options controlling capacity-based eviction behavior of the in-memory cache.</summary>
internal sealed class EngineEvictionOptions
{
    /// <summary>Gets the maximum number of live entries before evictions are triggered.</summary>
    internal int? Capacity { get; init; }

    /// <summary>Gets a value indicating whether to enable proactive eviction at the node's high estimated memory threshold.</summary>
    internal bool EvictOnMemoryPressure { get; init; }

    internal bool Enabled => Capacity != null || EvictOnMemoryPressure;

    /// <summary>Gets the eviction policy to use when capacity is exceeded.</summary>
    internal EngineEvictionPolicy Policy { get; init; } = EngineEvictionPolicy.Lru;
}
