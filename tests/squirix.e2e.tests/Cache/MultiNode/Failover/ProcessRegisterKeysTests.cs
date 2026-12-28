using System;
using System.Collections.Generic;
using System.Globalization;
using System.Threading.Tasks;
using Squirix.Server.TestKit.Networking;
using Squirix.Testing.ClusterHosting.Cache.MultiNode.Failover;
using Squirix.Transport.Wire.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.E2ETests.Cache.MultiNode.Failover;

/// <summary>Process faults must target the same data groups the register and disk workloads exercise.</summary>
public sealed class ProcessRegisterKeysTests
{
    /// <summary>Each schedule index gets fresh keys for every group. All six disk probes share the target.</summary>
    /// <param name="replicas">Number of founding ranges.</param>
    [Test]
    [Arguments(3)]
    [Arguments(5)]
    public async Task SelectsCompleteKeysForEachOwner(int replicas)
    {
        // Intentionally unequal intervals catch helpers that assume equal founding shares.
        var ranges = new DynamicTopologyProbe.Interval[replicas];
        var space = UInt128.One << 64;
        UInt128 lower = 0;
        for (var i = 0; i < ranges.Length; i++)
        {
            var upper = space * uint.CreateChecked(i + 2) / uint.CreateChecked(replicas + 1);
            var id = i.ToString(CultureInfo.InvariantCulture);
            ranges[i] = new DynamicTopologyProbe.Interval(lower, upper, id, id, 1);
            lower = upper;
        }

        var seen = new HashSet<string>(StringComparer.Ordinal);
        for (var step = 0; step < 11; step++)
        {
            var keys = ProcessRegisterKeys.KeysForStep(ranges, step);
            _ = await Assert.That(keys.Length).IsEqualTo(replicas);
            for (var i = 0; i < replicas; i++)
            {
                var hash = RangePartitioner.Hash(keys[i]);
                _ = await Assert.That(hash >= ranges[i].Start && hash < ranges[i].End).IsTrue();
                _ = await Assert.That(seen.Add(keys[i])).IsTrue();
                _ = await Assert.That(keys[i]).StartsWith(string.Create(CultureInfo.InvariantCulture, $"step-{step}-{i}:"), StringComparison.Ordinal);
            }
        }

        var disk = ProcessRegisterKeys.DiskKeys(in ranges[0]);
        _ = await Assert.That(disk.Length).IsEqualTo(6);
        foreach (var key in disk)
        {
            _ = await Assert.That(RangePartitioner.Hash(key) < ranges[0].End).IsTrue();
            _ = await Assert.That(seen.Add(key)).IsTrue();
        }
    }
}
