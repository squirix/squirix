using System;
using System.Threading;
using System.Threading.Tasks;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.ChaosTests.Cluster;

/// <summary>Transfers and reads a populated range whose acknowledged data exceed a closed group snapshot.</summary>
public sealed class DynamicLargeTransferTests
{
    /// <summary>Reads may agree between milliseconds, but even a one-tick gap rules out a common deadline.</summary>
    [Test]
    [Explicit]
    [Property("Suite", "DynamicProcess")]
    public async Task DeadlineIntersectionPreservesTicks()
    {
        var origin = DateTime.UnixEpoch;
        var window = new DynamicLargeTransferScenario.DeadlineWindow(0, long.MaxValue)
            .Intersect(origin.AddTicks(889), origin.AddTicks(19_124))
            .Intersect(origin.AddTicks(-103), origin.AddTicks(8_753));

        _ = await Assert.That(window.First).IsEqualTo(origin.Ticks + 889);
        _ = await Assert.That(window.Last).IsEqualTo(origin.Ticks + 8_753);

        var disjoint = window.Intersect(origin.AddTicks(8_754), origin.AddTicks(19_124));
        _ = await Assert.That(disjoint.First).IsGreaterThan(disjoint.Last);
    }

    /// <summary>Every large value and deadline survives bounded range movement and physical target-leader loss.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Timeout(720_000)]
    public Task MovesMoreThanClosedSnapshotSize(CancellationToken token) => DynamicProcessScenario.RunLargeTransferAsync(token);
}
