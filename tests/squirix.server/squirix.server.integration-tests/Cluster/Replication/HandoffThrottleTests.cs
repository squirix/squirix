using System;
using System.Threading.Tasks;
using Squirix.Server.Node.Services;
using Squirix.Testing;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>Verifies that foreground pressure reduces handoff load and sustained recovery restores capacity gradually.</summary>
public sealed class HandoffThrottleTests
{
    /// <summary>Pressure immediately reduces the limits and recovery observes a cooldown.</summary>
    [Test]
    public async Task PressureReducesWorkBeforeSlowRamp()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UnixEpoch);
        var throttle = new CatalogHandoffThrottle(4, clock);
        throttle.Observe(true, false);
        _ = await Assert.That(throttle.Limit).IsEqualTo(1);
        for (var i = 0; i < 4; i++)
        {
            clock.Advance(TimeSpan.FromSeconds(1));
            throttle.Observe(true, false);
        }

        _ = await Assert.That((throttle.Limit, throttle.KeyBudget, throttle.ReadAhead)).IsEqualTo((4, 64, 3));
        throttle.Observe(false, true);
        _ = await Assert.That((throttle.Limit, throttle.KeyBudget, throttle.ReadAhead)).IsEqualTo((2, 16, 1));

        clock.Advance(TimeSpan.FromSeconds(2));
        throttle.Observe(true, false);
        _ = await Assert.That(throttle.Limit).IsEqualTo(2);
        clock.Advance(TimeSpan.FromSeconds(1));
        throttle.Observe(false, false);
        _ = await Assert.That(throttle.Limit).IsEqualTo(2);
        throttle.Observe(true, false);
        _ = await Assert.That((throttle.Limit, throttle.KeyBudget, throttle.ReadAhead)).IsEqualTo((3, 64, 3));

        var paused = new CatalogHandoffThrottle(0, clock);
        paused.Observe(true, false);
        _ = await Assert.That(paused.Limit).IsEqualTo(0);
    }
}
