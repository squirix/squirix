using System;
using System.IO;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Transport;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.TestKit;
using Squirix.Testing;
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

        var claim = new CatalogTransferClaim(0, Guid.NewGuid(), Guid.NewGuid(), 1, 3);
        var cursor = claim with { Cursor = HandoffBoundary.FromKey("test", "a"u8), CursorIndex = 4 };
        var pending = cursor with { Batch = new CatalogTransferBatch(5, HandoffBoundary.FromKey("test", "b"u8)) };
        var aborted = pending with { Batch = pending.Batch with { DecisionIndex = 6 } };
        _ = await Assert.That((Priority(aborted), Priority(pending), Priority(cursor), Priority(claim))).IsEqualTo((0, 1, 2, 3));

        static int Priority(CatalogTransferClaim transfer)
        {
            return (int)RangeBatchScheduler.Classify(transfer.Batch?.DecisionIndex, transfer.Cursor != null);
        }
    }

    /// <summary>The planning request carries distinct key and byte limits without changing the named transfer.</summary>
    [Test]
    public async Task WireCarriesIndependentPlanningLimits()
    {
        var intent = new HandoffInterval(1, Guid.NewGuid(), Guid.NewGuid(), 1, 3, 0, null, null);
        var request = new HandoffPeerRequest
        {
            Cluster = Guid.NewGuid(),
            Intent = intent,
            Step = HandoffPeerStep.Plan,
            Sequence = 32,
            PlanningBytes = HandoffFields.ImageChunkBytes,
        };
        var decoded = HandoffPeerRequest.Parser.ParseFrom(request.ToByteArray());
        _ = await Assert.That((decoded.Intent, decoded.Sequence, decoded.PlanningBytes)).IsEqualTo((intent, 32, HandoffFields.ImageChunkBytes));

        var invalid = new HandoffPeerRequest
        {
            Cluster = request.Cluster,
            Intent = intent,
            Step = request.Step,
            Sequence = request.Sequence,
            PlanningBytes = CatalogHandoffThrottle.MaximumBytes + 1,
        };
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(invalid, static request => _ = HandoffPeerRequest.Parser.ParseFrom(request.ToByteArray()));
    }
}
