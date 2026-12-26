using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.TestKit.Networking;
using Squirix.Transport.Wire.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.E2ETests.Cluster;

/// <summary>Verifies complete empty and populated expansion and cold recovery with real processes.</summary>
public sealed class DynamicWholeBalanceTests
{
    /// <summary>Balances an empty RF3 cluster before exercising every group and cold recovery.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Timeout(9_600_000)]
    public Task EmptyRfThreeExpansionBalancesAllRanges(CancellationToken token) => DynamicProcessScenario.RunWholeBalanceAsync(3, false, token);

    /// <summary>Balances an empty RF5 cluster before exercising every group and cold recovery.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Timeout(9_600_000)]
    public Task EmptyRfFiveExpansionBalancesAllRanges(CancellationToken token) => DynamicProcessScenario.RunWholeBalanceAsync(5, false, token);

    /// <summary>Transfers confirmed data across the entire RF3 hash space and reads it again after a cold restart.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Timeout(9_600_000)]
    public Task PopulatedRfThreeBalancesAllRanges(CancellationToken token) => DynamicProcessScenario.RunWholeBalanceAsync(3, true, token);

    /// <summary>Transfers confirmed data across the entire RF5 hash space and reads it again after a cold restart.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Timeout(9_600_000)]
    public Task PopulatedRfFiveBalancesAllRanges(CancellationToken token) => DynamicProcessScenario.RunWholeBalanceAsync(5, true, token);

    /// <summary>Verifies balanced placement and direct reads after an operator admits a new member.</summary>
    /// <param name="replicas">Number of founding voters.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Explicit]
    [Arguments(3)]
    [Arguments(5)]
    [Timeout(55_000)]
    public Task OperatorExpandsFounders(int replicas, CancellationToken token) =>
        DynamicProcessScenario.RunAsync(replicas, DynamicProcessScenario.Scenario.OperatorExpansion, token);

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
                var key = DynamicTopologyProbe.FindRangeKey(prefix, start, end);
                _ = await Assert.That(key).IsNotNull();
                _ = await Assert.That(key!).StartsWith(prefix, StringComparison.Ordinal);
                var hash = RangePartitioner.Hash(key!);
                _ = await Assert.That(hash >= start && hash < end).IsTrue();
            }
    }
}
