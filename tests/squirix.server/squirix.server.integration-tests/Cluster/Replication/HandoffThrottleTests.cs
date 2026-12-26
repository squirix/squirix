using System;
using System.IO;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Transport;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.TestKit;
using Squirix.Testing;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>Verifies adaptive handoff scheduling with deterministic pressure and clock samples.</summary>
public sealed class HandoffThrottleTests
{
    /// <summary>Storage and CPU samples reduce different limits and recovery is gradual.</summary>
    [Test]
    public async Task LimitsRecoverIndependentlyAfterCooldown()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UnixEpoch);
        var throttle = new CatalogHandoffThrottle(4, clock);
        for (var i = 0; i < 3; i++)
        {
            clock.Advance(TimeSpan.FromSeconds(1));
            throttle.Observe(true, HandoffPressure.None);
        }

        var maximumBytes = throttle.ByteBudget;
        _ = await Assert.That((throttle.Limit, throttle.KeyBudget, throttle.ReadAhead)).IsEqualTo((4, 64, 3));
        throttle.Observe(false, HandoffPressure.Storage);
        _ = await Assert.That((throttle.Limit, throttle.KeyBudget, throttle.ByteBudget, throttle.ReadAhead))
            .IsEqualTo((2, 64, maximumBytes / 2, 1));
        _ = await Assert.That(throttle.CanPrecopy).IsFalse();

        throttle.Observe(false, HandoffPressure.Storage);
        _ = await Assert.That(throttle.ByteBudget).IsEqualTo(maximumBytes / 2);

        clock.Advance(TimeSpan.FromSeconds(2));
        throttle.Observe(true, HandoffPressure.Cpu);
        _ = await Assert.That((throttle.Limit, throttle.KeyBudget, throttle.ByteBudget)).IsEqualTo((1, 32, maximumBytes / 2));

        clock.Advance(TimeSpan.FromSeconds(1));
        throttle.Observe(false, HandoffPressure.None);
        _ = await Assert.That(throttle.ReadAhead).IsEqualTo(1);
        throttle.Observe(true, HandoffPressure.None);
        _ = await Assert.That((throttle.Limit, throttle.KeyBudget, throttle.ByteBudget, throttle.ReadAhead))
            .IsEqualTo((1, 32, (maximumBytes / 2) + (1024 * 1024), 2));

        clock.Advance(TimeSpan.FromSeconds(2));
        throttle.Observe(true, HandoffPressure.None);
        _ = await Assert.That((throttle.Limit, throttle.KeyBudget, throttle.ReadAhead)).IsEqualTo((2, 48, 3));
        _ = await Assert.That(throttle.CanPrecopy).IsTrue();
    }

    /// <summary>Foreground pressure and an operator pause only disable new work.</summary>
    [Test]
    public async Task DecidedWorkHasPriorityDuringPause()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UnixEpoch);
        var throttle = new CatalogHandoffThrottle(4, clock);
        throttle.Observe(false, HandoffPressure.Foreground | HandoffPressure.Memory);
        _ = await Assert.That((throttle.CanStart, throttle.CanPrecopy)).IsEqualTo((false, false));

        var paused = new CatalogHandoffThrottle(0, clock);
        paused.Observe(true, HandoffPressure.None);
        _ = await Assert.That((paused.Limit, paused.DrainLimit, paused.CanStart, paused.CanPrecopy)).IsEqualTo((0, 1, false, false));

        var parent = new RangeRoute(Guid.NewGuid(), 0, RangeBoundaryCodec.EndOfSpace, Guid.NewGuid(), 1);
        var next = parent with { Id = Guid.NewGuid(), Owner = Guid.NewGuid(), Epoch = 2 };
        var change = new RangeChange(Guid.NewGuid(), Guid.NewGuid(), 1, 1, [parent], [next]);
        var cursor = change with { After = HandoffBoundary.FromKey("test", "a"u8) };
        var pending = new RangeDecision(cursor, 5);
        var aborted = pending with { Decision = 6, DecisionTerm = 1, Aborted = true };
        _ = await Assert.That((Priority(cursor, aborted), Priority(cursor, pending), Priority(cursor, null), Priority(change, null)))
            .IsEqualTo((0, 1, 2, 3));
        return;

        static int Priority(RangeChange work, RangeDecision? reservation)
        {
            return Convert.ToInt32(RangeBatchScheduler.Classify(reservation?.Decision, work.After != null), System.Globalization.CultureInfo.InvariantCulture);
        }
    }

    /// <summary>The planning request carries distinct key and byte limits without changing the named transfer.</summary>
    [Test]
    public async Task WireCarriesIndependentPlanningLimits()
    {
        var parent = new RangeRoute(Guid.NewGuid(), 0, RangeBoundaryCodec.EndOfSpace, Guid.NewGuid(), 1);
        var intent = new RangeTransferIdentity(Guid.NewGuid(), Guid.NewGuid(), Guid.NewGuid(), parent, 0, parent.End, Guid.NewGuid(), 1, 1, null, null);
        var request = Plan(32, HandoffFields.ImageChunkBytes);
        var decoded = RangePeerFrame.Parser.ParseFrom(request.ToByteArray());
        _ = await Assert.That(decoded.IsRequest()).IsTrue();
        _ = await Assert.That((decoded.Identity, decoded.MaximumKeys, decoded.ByteBudget)).IsEqualTo((intent, 32, HandoffFields.ImageChunkBytes));
        Reject(Plan(32, CatalogHandoffThrottle.MaximumBytes + 1));
        Reject(Plan(32, HandoffFields.ImageChunkBytes - 1));
        Reject(Plan(HandoffFields.MaximumPlannedKeys + 1, HandoffFields.ImageChunkBytes));
        return;

        RangePeerFrame Plan(int keys, int bytes)
        {
            return new RangePeerFrame
            {
                Action = RangePeerAction.Plan,
                Group = parent.Owner,
                Identity = intent,
                MaximumKeys = keys,
                ByteBudget = bytes,
            };
        }

        static void Reject(RangePeerFrame invalid)
        {
            _ = NodeExceptionAssert.For<InvalidDataException>().Throws(invalid, static frame => _ = RangePeerFrame.Parser.ParseFrom(frame.ToByteArray()));
        }
    }
}
