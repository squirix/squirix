using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Testing;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.Node.Services.RangeBatchScheduler;
using static Squirix.Server.UnitTests.Node.Services.RangeBatchSetup;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Admission and durable progress under sustained pressure.</summary>
public sealed class RangePressureTests
{
    /// <summary>A retry skips the current turn. A measured quorum loss also cools subsequent turns.</summary>
    [Test]
    public async Task RetryAloneDoesNotSignalQuorumLoss()
    {
        var clock = new FakeTimeProvider();
        var scheduler = new RangeBatchScheduler(clock, 2);
        clock.Advance(TimeSpan.FromSeconds(1));
        scheduler.Observe(true, HandoffPressure.None);
        scheduler.Observe(false, HandoffPressure.None, true);
        _ = await Assert.That(scheduler.TryStartSplit(true)).IsFalse();
        scheduler.Observe(true, HandoffPressure.None);
        _ = await Assert.That(scheduler.TryStartSplit(true)).IsTrue();
        scheduler.Observe(false, HandoffPressure.Quorum, true);
        _ = await Assert.That(scheduler.TryStartSplit()).IsFalse();
        scheduler.Observe(true, HandoffPressure.None);
        _ = await Assert.That(scheduler.TryStartSplit(true)).IsFalse();
    }

    /// <summary>Disk pressure permits slow serial progress but stops overlap until the healthy window recovers.</summary>
    [Test]
    public async Task DiskPressureStopsParallelAdmission()
    {
        var clock = new FakeTimeProvider();
        var scheduler = new RangeBatchScheduler(clock, 2);
        _ = await Assert.That(scheduler.TryStartSplit(true)).IsFalse();
        clock.Advance(TimeSpan.FromSeconds(1));
        scheduler.Observe(true, HandoffPressure.None);
        _ = await Assert.That(scheduler.TryStartSplit(true)).IsTrue();
        scheduler.Observe(false, HandoffPressure.Storage);
        clock.Advance(TimeSpan.FromSeconds(1));
        _ = await Assert.That(scheduler.TryStartSplit(true)).IsFalse();
        _ = await Assert.That(scheduler.TryStartSplit()).IsTrue();
        scheduler.Observe(true, HandoffPressure.None);
        _ = await Assert.That(scheduler.TryStartSplit(true)).IsFalse();
        clock.Advance(TimeSpan.FromSeconds(2));
        scheduler.Observe(true, HandoffPressure.None);
        _ = await Assert.That(scheduler.TryStartSplit(true)).IsTrue();
        scheduler.Observe(true, HandoffPressure.StorageBlocked);
        clock.Advance(TimeSpan.FromSeconds(5));
        _ = await Assert.That(scheduler.TryStartSplit()).IsFalse();
        _ = await Assert.That(scheduler.TryStartSplit(true)).IsFalse();
    }

    /// <summary>Compare both real admission paths with a fixed timeline, including late polls and hard vetoes.</summary>
    [Test]
    public async Task PressureTraceMatchesAdmissionModel()
    {
        var clock = new FakeTimeProvider();
        var state = Catalog();
        var scheduler = new RangeBatchScheduler(clock, 4);
        var work = Candidate(state, 0, 1);
        var signal = HandoffPressure.Storage;
        var host = new RangeHostWork(_ => new CatalogHandoffLoad.Sample(signal), clock);
        await StepAsync(0, signal, false);
        await StepAsync(199, signal, false);
        await StepAsync(1, signal | HandoffPressure.Foreground, true);
        await StepAsync(199, HandoffPressure.Cpu, false);
        await StepAsync(1, HandoffPressure.Backlog, true);
        await StepAsync(5000, HandoffPressure.Storage | HandoffPressure.StorageBlocked, false);
        await StepAsync(5000, HandoffPressure.Memory | HandoffPressure.Cpu, false);
        await StepAsync(5000, HandoffPressure.Quorum | HandoffPressure.Backlog, false);
        await StepAsync(0, HandoffPressure.Storage, true);
        await StepAsync(0, HandoffPressure.Storage, false);
        await StepAsync(0, HandoffPressure.None, true);
        return;

        async Task StepAsync(int elapsed, HandoffPressure pressure, bool expected)
        {
            clock.Advance(TimeSpan.FromMilliseconds(elapsed));
            signal = pressure;
            scheduler.Observe(false, signal);
            using var plan = host.AcquirePlan();
            var admitted = scheduler.TryAcquire(state, [work], "a", out var lease);
            using (lease)
            {
                _ = await Assert.That((plan != null, admitted)).IsEqualTo((expected, expected));
                if (expected)
                {
                    using var duplicate = host.AcquirePlan();
                    _ = await Assert.That(duplicate).IsNull();
                    _ = await Assert.That(scheduler.TryStartSplit()).IsFalse();
                }
            }
        }
    }

    /// <summary>Repeated slow successful writes must not postpone every new interval.</summary>
    [Test]
    public async Task SlowAppendsAllowBoundedProgress()
    {
        var clock = new FakeTimeProvider();
        var state = Catalog();
        var scheduler = new RangeBatchScheduler(clock, 4);
        var first = Candidate(state, 0, 1);
        var other = Candidate(state, 3, 4);
        Work[] candidates = [first, other];
        var owners = new HashSet<Guid>();
        scheduler.Observe(false, HandoffPressure.Storage);
        _ = await Assert.That(scheduler.TryAcquire(state, candidates, "a", out _)).IsFalse();
        for (var turn = 0; turn < 6; turn++)
        {
            clock.Advance(TimeSpan.FromMilliseconds(500));
            scheduler.Observe(true, HandoffPressure.Storage);
            using (var lease = Take(scheduler, state, candidates))
            {
                _ = owners.Add(lease.Work.Identity.Parent.Owner);
                _ = await Assert.That(lease.KeyBudget).IsEqualTo(CatalogHandoffThrottle.MinimumKeys);
                _ = await Assert.That(lease.ByteBudget).IsEqualTo(CatalogHandoffThrottle.MinimumBytes);
                _ = await Assert.That(lease.ReadAhead).IsEqualTo(1);
                _ = await Assert.That(lease.AllowPrecopy).IsFalse();
            }

            _ = await Assert.That(scheduler.TryAcquire(state, candidates, "a", out _)).IsFalse();
        }

        _ = await Assert.That(owners.Count).IsEqualTo(2);
    }

    /// <summary>A new leader drains only the exact reservation during loss of majority. Split consumes the next soft turn.</summary>
    [Test]
    public async Task SuccessorDrainsAndSharesSplitBudget()
    {
        var clock = new FakeTimeProvider();
        var state = Catalog();
        var work = Candidate(state, 0, 1);
        var pending = Reserve(state, work);
        var successor = new RangeBatchScheduler(clock, 4);
        successor.Observe(false, HandoffPressure.Quorum);
        clock.Advance(TimeSpan.FromSeconds(1));
        _ = await Assert.That(successor.TryStartSplit()).IsFalse();
        _ = await Assert.That(successor.TryAcquire(state, [work], "a", out _)).IsFalse();
        using (Take(successor, pending, work with { Phase = Phase.Frozen }))
            _ = await Assert.That(successor.TryStartSplit()).IsFalse();

        successor.Observe(true, HandoffPressure.Storage);
        _ = await Assert.That(successor.TryStartSplit()).IsTrue();
        _ = await Assert.That(successor.TryAcquire(state, [work], "a", out _)).IsFalse();
        clock.Advance(TimeSpan.FromMilliseconds(200));
        using var turn = Take(successor, state, work);
    }

    /// <summary>Two independently throttled gates must eventually record a durable reservation, even across a lost first turn.</summary>
    /// <param name="token">Cancels the scenario.</param>
    [Test]
    public async Task SustainedPressureRecordsReservation(CancellationToken token)
    {
        var clock = new FakeTimeProvider();
        var state = Catalog();
        var first = Candidate(state, 4, 0);
        var scheduler = new RangeBatchScheduler(clock, 4);
        var source = new RangeHostWork(static _ => new CatalogHandoffLoad.Sample(HandoffPressure.Storage), clock);
        var plans = 0;
        var peers = new RangeHandoffDriver.Peers(
            static (_, _, _) => throw new InvalidOperationException(),
            static (_, _, _) => throw new InvalidOperationException(),
            (command, _) =>
            {
                state = RangeDecisionLedger.Apply(state, command.Range!, state.Revision + 1, 3);
                return Task.FromResult(state);
            },
            static (_, _) => throw new InvalidOperationException())
        {
            PlanAsync = async (id, keys, bytes, cancellation) =>
            {
                cancellation.ThrowIfCancellationRequested();
                plans++;
                _ = await Assert.That((keys, bytes)).IsEqualTo((16, HandoffFields.ImageChunkBytes));
                using var plan = source.AcquirePlan();
                _ = await Assert.That(plan != null).IsEqualTo(plans == 2);
                if (plan == null)
                    throw new ServerCallException(FrameStatus.Unavailable, "Source deferred the first sample.");
                _ = await Assert.That(id.Attempt).IsEqualTo(first.Identity.Attempt);
                return new RangeBatchFrontier(null, 1, 32, false);
            },
        };
        var driver = new RangeHandoffDriver(scheduler, "a", peers);
        scheduler.Observe(false, HandoffPressure.Storage);
        _ = await Assert.That(await driver.AdvanceAsync(state, [first], token)).IsFalse();
        clock.Advance(TimeSpan.FromMilliseconds(200));
        scheduler.Observe(false, HandoffPressure.Storage);
        _ = await Assert.That(driver.AdvanceAsync(state, [first], token)).Throws<ServerCallException>();
        _ = await Assert.That(state.Ranges!.Metadata.Decisions.Length).IsEqualTo(0);
        clock.Advance(TimeSpan.FromMilliseconds(200));
        scheduler.Observe(false, HandoffPressure.Storage);
        _ = await Assert.That(await driver.AdvanceAsync(state, [first], token)).IsTrue();
        _ = await Assert.That(plans).IsEqualTo(2);
        var pending = RangeHandoffWorker.Pending(state);
        _ = await Assert.That(pending.Count).IsEqualTo(1);
        _ = await Assert.That(pending[0].Identity.Attempt).IsEqualTo(first.Identity.Attempt);
        _ = await Assert.That(pending[0].Phase).IsEqualTo(Phase.Frozen);
    }
}
