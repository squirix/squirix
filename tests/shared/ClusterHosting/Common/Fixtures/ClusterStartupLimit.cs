using System;

namespace Squirix.Testing.ClusterHosting.Fixtures;

/// <summary>Bounds simultaneous host initialization independently of test scheduling.</summary>
internal static class ClusterStartupLimit
{
    /// <summary>Gets the number of hosts that can start together.</summary>
    internal static int MaxConcurrentHostStartups { get; } = Math.Min(Environment.ProcessorCount, Math.Clamp(Environment.ProcessorCount / 6, 2, 4));
}
