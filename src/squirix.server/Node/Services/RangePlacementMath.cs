using System;
using Squirix.Server.Cluster.Dynamic;

namespace Squirix.Server.Node.Services;

internal static class RangePlacementMath
{
    internal static long Scale(long amount, long part, long total) => checked((long)(((Int128)amount * part) / total));

    internal static long Rate(long amount, long ticks) => Divide((Int128)amount * TimeSpan.TicksPerSecond, ticks);

    internal static long Divide(Int128 value, long divisor) => checked((long)((value + divisor - 1) / divisor));

    internal static RangePlacementResources Max(in RangePlacementResources a, in RangePlacementResources b) =>
        new(
            Math.Max(a.Memory, b.Memory),
            Math.Max(a.Disk, b.Disk),
            Math.Max(a.Cpu, b.Cpu),
            Math.Max(a.Network, b.Network),
            Math.Max(a.Flush, b.Flush));

    internal static RangePlacementResources Add(in RangePlacementResources a, in RangePlacementResources b) =>
        new(
            checked(a.Memory + b.Memory),
            checked(a.Disk + b.Disk),
            checked(a.Cpu + b.Cpu),
            checked(a.Network + b.Network),
            checked(a.Flush + b.Flush));

    internal static RangePlacementResources Subtract(in RangePlacementResources a, in RangePlacementResources b) =>
        new(
            checked(a.Memory - b.Memory),
            checked(a.Disk - b.Disk),
            checked(a.Cpu - b.Cpu),
            checked(a.Network - b.Network),
            checked(a.Flush - b.Flush));

    internal static RangePlacementResources ProjectSettled(
        in RangePlacementScoring.Host host,
        (string Source, string Destination) nodes,
        in RangePlacementResources shift,
        in RangePlacementResources replica,
        bool sends,
        bool receivesReplica)
    {
        var (source, destination) = nodes;
        var settled = host.Before;
        if (!string.Equals(destination, source, StringComparison.Ordinal))
        {
            if (string.Equals(host.Node, source, StringComparison.Ordinal))
                settled = Subtract(in settled, in shift);
            if (string.Equals(host.Node, destination, StringComparison.Ordinal))
                settled = Add(in settled, in shift);
        }

        if (receivesReplica)
        {
            if (!sends)
                settled = Add(in settled, in replica);
            else if (string.Equals(host.Node, destination, StringComparison.Ordinal) && !string.Equals(source, destination, StringComparison.Ordinal))
                settled = Add(in settled, replica with { Cpu = 0 });
        }

        return settled;
    }
}
