namespace Squirix.Server.Cluster.Dynamic;

/// <summary>Memory and disk bytes, CPU and network rates, and flush time in a fixed policy window.</summary>
/// <param name="Memory">Memory in bytes.</param>
/// <param name="Disk">Disk space in bytes.</param>
/// <param name="Cpu">CPU demand.</param>
/// <param name="Network">Network rate.</param>
/// <param name="Flush">Flush time.</param>
[System.Runtime.InteropServices.StructLayout(System.Runtime.InteropServices.LayoutKind.Auto)]
internal readonly record struct RangePlacementResources(long Memory, long Disk, long Cpu, long Network, long Flush)
{
    internal bool Positive => Memory > 0 && Disk > 0 && Cpu > 0 && Network > 0 && Flush > 0;

    internal bool Nonnegative => Memory >= 0 && Disk >= 0 && Cpu >= 0 && Network >= 0 && Flush >= 0;
}
