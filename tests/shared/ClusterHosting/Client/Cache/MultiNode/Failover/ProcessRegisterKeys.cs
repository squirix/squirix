extern alias Sdk;

using System;
using System.Globalization;
using Sdk::Squirix.Transport.Wire.Primitives;
using Squirix.Server.TestKit.Networking;

namespace Squirix.Testing.ClusterHosting.Cache.MultiNode.Failover;

/// <summary>Selects complete wire keys inside the actual ranges announced by the process cluster.</summary>
internal static class ProcessRegisterKeys
{
    internal static string[] DiskKeys(in DynamicTopologyProbe.Interval target)
    {
        var keys = new string[6];
        for (var i = 0; i < keys.Length; i++)
            keys[i] = Find(in target, string.Create(CultureInfo.InvariantCulture, $"confirmed-{i}:"));
        return keys;
    }

    internal static string[] KeysForStep(DynamicTopologyProbe.Interval[] ranges, int step)
    {
        var keys = new string[ranges.Length];
        for (var i = 0; i < keys.Length; i++)
            keys[i] = Find(in ranges[i], string.Create(CultureInfo.InvariantCulture, $"step-{step}-{i}:"));
        return keys;
    }

    private static string Find(in DynamicTopologyProbe.Interval range, string prefix)
    {
        for (var i = 0; i < 65536; i++)
        {
            var key = string.Create(CultureInfo.InvariantCulture, $"{prefix}{i}");
            var hash = RangePartitioner.Hash(key);
            if (hash >= range.Start && hash < range.End)
                return key;
        }

        throw new InvalidOperationException($"No register key with prefix {prefix} mapped to group {range.Group}.");
    }
}
