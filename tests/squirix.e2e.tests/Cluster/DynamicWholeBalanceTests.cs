using System;
using System.Threading.Tasks;
using Squirix.Server.TestKit.Networking;
using Squirix.Transport.Wire.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.E2ETests.Cluster;

/// <summary>Checks the generated keys for the full rebalance workload.</summary>
public sealed class DynamicWholeBalanceTests
{
    /// <summary>Every final workload key must stay inside its selected 64-bit interval.</summary>
    /// <param name="groups">Group count after admission.</param>
    [Test]
    [Arguments(4)]
    [Arguments(6)]
    public async Task FreshKeysCoverExpandedGroups(int groups)
    {
        var space = UInt128.One << 64;
        foreach (var prefix in new[] { "before-restart-", "after-restart-" })
            for (var i = 0; i < groups; i++)
            {
                var start = space * uint.CreateChecked(i) / uint.CreateChecked(groups);
                var end = space * uint.CreateChecked(i + 1) / uint.CreateChecked(groups);
                var key = await Assert.That(DynamicTopologyProbe.FindRangeKey(prefix, start, end)).IsNotNull();
                _ = await Assert.That(key).StartsWith(prefix, StringComparison.Ordinal);
                var hash = RangePartitioner.Hash(key);
                _ = await Assert.That(hash >= start && hash < end).IsTrue();
            }
    }
}
