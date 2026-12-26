using System;
using System.Threading.Tasks;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Testing;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>AR23–25, AR38. A detached window is usable only with complete, fresh counters for its policy.</summary>
public sealed class RangeTelemetryTests
{
    private static readonly Guid Group = new(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1);
    private static readonly Guid Range = new(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2);
    private static readonly RangeSamplingPolicy Policy = new(1, 7, 2);

    /// <summary>Checks that replay client trace separates transfer churn and uncertain attempts.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task TraceSeparatesChurnFromUncertainty()
    {
        // Frozen replay with an ambiguous write and a retry. Only successful completions carry demand.
        (ulong Hash, bool Write, int Latency, RangeClientOutcome Outcome)[] trace =
        [
            (9, true, 12, RangeClientOutcome.Ambiguous),
            (9, true, 4, RangeClientOutcome.Success),
            (8, false, 9, RangeClientOutcome.Success),
            (7, true, 18, RangeClientOutcome.LocalGrant),
            (6, true, 19, RangeClientOutcome.Capacity),
            (5, true, 20, RangeClientOutcome.Refused),
            (4, false, 21, RangeClientOutcome.Failed),
        ];
        var first = Replay(trace);
        Array.Reverse(trace);
        var second = Replay(trace);
        _ = await Assert.That(first.Rows.Length).IsEqualTo(2);
        _ = await Assert.That(first.Rows[0].Group).IsEqualTo(Group);
        _ = await Assert.That(first.Rows[1].Group).IsEqualTo(Range);
        _ = await Assert.That(first.Rows[1].TransferBytes).IsEqualTo(300L);
        _ = await Assert.That(first.Rows[1].Completed).IsEqualTo(0L);
        _ = await Assert.That(first.Rows[1].P99Ticks).IsNull();

        var row = first.Rows[0];
        var replay = second.Rows[0];
        _ = await Assert.That(row).IsEqualTo(replay with { Keys = row.Keys, Histogram = row.Histogram });
        _ = await Assert.That(row.Keys.AsSpan().SequenceEqual(replay.Keys)).IsTrue();
        _ = await Assert.That(row.Histogram.AsSpan().SequenceEqual(replay.Histogram)).IsTrue();
        _ = await Assert.That(row.Reads).IsEqualTo(1L);
        _ = await Assert.That(row.Writes).IsEqualTo(1L);
        _ = await Assert.That(row.ClientBytes).IsEqualTo(70L);
        _ = await Assert.That(row.QueueTicks).IsEqualTo(14L);
        _ = await Assert.That(row.ServiceTicks).IsEqualTo(89L);
        _ = await Assert.That(row.ApplyTicks).IsEqualTo(21L);
        _ = await Assert.That(row.TransferTicks).IsEqualTo(120L);
        _ = await Assert.That(row.Refusals).IsEqualTo(3L);
        _ = await Assert.That(row.LocalGrantExhaustions).IsEqualTo(1L);
        _ = await Assert.That(row.CapacityExhaustions).IsEqualTo(1L);
        _ = await Assert.That(row.Failures).IsEqualTo(1L);
        _ = await Assert.That(row.Ambiguous).IsEqualTo(1L);
        _ = await Assert.That(row.ReplicaWrites).IsEqualTo(2L);
        _ = await Assert.That(row.ReplicaBytes).IsEqualTo(130L);
        _ = await Assert.That(row.Expirations).IsEqualTo(1L);
        _ = await Assert.That(row.Evictions).IsEqualTo(1L);
        _ = await Assert.That(row.TransferBytes).IsEqualTo(500L);
        _ = await Assert.That(row.P99Ticks).IsEqualTo(9L);
        RangeDemandKey[] expected = [new(8, 1, 0), new(9, 1, 0)];
        _ = await Assert.That(row.Keys.AsSpan().SequenceEqual(expected)).IsTrue();
    }

    /// <summary>Checks that only complete zero demand is idle and fresh thresholds are inclusive.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task IdleNeedsCompleteZeroDemand()
    {
        var clock = new FakeTimeProvider();
        var meter = new RangeTelemetry(clock);
        var startup = Finish(meter, clock);
        _ = await Assert.That(startup.Confidence(null, clock, clock.GetTimestamp())).IsEqualTo(RangeConfidence.Missing);
        var idle = Finish(meter, clock);
        _ = await Assert.That(idle.Confidence(null, clock, clock.GetTimestamp())).IsEqualTo(RangeConfidence.Idle);

        meter.Client(Group, Range, 0, true, 1, (3, 0), RangeClientOutcome.Refused);
        var refused = Finish(meter, clock);
        _ = await Assert.That(refused.Confidence(refused.Rows[0], clock, clock.GetTimestamp())).IsEqualTo(RangeConfidence.Sparse);
        for (var i = 0; i < 100; i++)
        {
            Success(meter);
            if (i < 99)
                meter.Client(Group, Group, 0, false, 1, (3, 0), RangeClientOutcome.Success);
        }

        var window = Finish(meter, clock);
        _ = await Assert.That(window.Rows[0].Range).IsEqualTo(Group);
        _ = await Assert.That(window.Confidence(window.Rows[0], clock, window.Ended)).IsEqualTo(RangeConfidence.Sparse);
        var ready = window.Rows[1];
        _ = await Assert.That(window.Confidence(ready, clock, window.Ended - 1)).IsEqualTo(RangeConfidence.Missing);
        clock.Advance(TimeSpan.FromSeconds(20));
        _ = await Assert.That(window.Confidence(ready, clock, clock.GetTimestamp())).IsEqualTo(RangeConfidence.Ready);
        clock.Advance(TimeSpan.FromTicks(1));
        _ = await Assert.That(window.Confidence(ready, clock, clock.GetTimestamp())).IsEqualTo(RangeConfidence.Stale);
        _ = await Assert.That(meter.Rotate(Policy).Complete).IsFalse();
    }

    /// <summary>Checks that policy change or skipped interval breaks continuity.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task PolicyOrGapResetsContinuity()
    {
        var clock = new FakeTimeProvider();
        var meter = Start(clock);
        var revised = Policy with { Revision = 8 };
        Success(meter);
        clock.Advance(TimeSpan.FromSeconds(10));
        var old = meter.Rotate(revised);
        _ = await Assert.That(old.Policy).IsEqualTo(Policy);
        _ = await Assert.That(old.Confidence(old.Rows[0], clock, old.Ended)).IsEqualTo(RangeConfidence.Missing);
        clock.Advance(TimeSpan.FromSeconds(10));
        var next = meter.Rotate(revised);
        _ = await Assert.That(next.Policy).IsEqualTo(revised);
        _ = await Assert.That(next.Complete).IsTrue();
        _ = await Assert.That(next.Sequence).IsEqualTo(old.Sequence + 1);
        _ = await Assert.That(next.Rows.Length).IsEqualTo(0);
        clock.Advance(TimeSpan.FromSeconds(9));
        _ = await Assert.That(meter.Rotate(revised).Complete).IsFalse();
        clock.Advance(TimeSpan.FromSeconds(20));
        _ = await Assert.That(meter.Rotate(revised).Complete).IsFalse();
    }

    /// <summary>Checks that cardinality overflow invalidates whole window but not its successor.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task OverflowOnlyInvalidatesCurrentWindow()
    {
        _ = await Assert.That(new RangeSamplingPolicy(1, 1, 4096).Valid).IsTrue();
        _ = await Assert.That(new RangeSamplingPolicy(1, 1, 4097).Valid).IsFalse();
        _ = await Assert.That(new RangeSamplingPolicy(1, 1, 0).Valid).IsFalse();
        _ = await Assert.That(new RangeSamplingPolicy(1, 0, 1).Valid).IsFalse();
        _ = await Assert.That(new RangeSamplingPolicy(2, 1, 1).Valid).IsFalse();
        var clock = new FakeTimeProvider();
        var meter = Start(clock);
        Success(meter);
        meter.Transfer(Range, Range, 1);
        meter.Transfer(Group, Group, 1);
        var overflow = Finish(meter, clock);
        _ = await Assert.That(overflow.Rows.Length).IsEqualTo(2);
        _ = await Assert.That(overflow.Confidence(overflow.Rows[0], clock, overflow.Ended)).IsEqualTo(RangeConfidence.Missing);
        _ = await Assert.That(overflow.Confidence(null, clock, overflow.Ended)).IsEqualTo(RangeConfidence.Missing);
        Success(meter);
        meter.Transfer(Group, Group, 1);
        var recovered = Finish(meter, clock);
        _ = await Assert.That(recovered.Complete).IsTrue();
        _ = await Assert.That(recovered.Rows.Length).IsEqualTo(2);
    }

    /// <summary>Checks that bad samples invalidate window without interrupting client or replication.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task BadSamplesDoNotBlockTraffic()
    {
        var clock = new FakeTimeProvider();
        var meter = Start(clock);
        meter.Client(Group, Range, 0, false, 1, (10, -1), RangeClientOutcome.Success);
        _ = await Assert.That(Finish(meter, clock).Complete).IsFalse();
        meter.Client(Group, Range, 0, false, 1, (10, 11), RangeClientOutcome.Success);
        _ = await Assert.That(Finish(meter, clock).Complete).IsFalse();
        meter.Client(Group, Range, 0, false, 1, (long.MaxValue, long.MaxValue), RangeClientOutcome.Success);
        Success(meter);
        _ = await Assert.That(Finish(meter, clock).Complete).IsFalse();
        meter.Applied(Group, Range, -1, false, null);
        _ = await Assert.That(Finish(meter, clock).Complete).IsFalse();
        meter.Transfer(Group, Range, -1);
        _ = await Assert.That(Finish(meter, clock).Complete).IsFalse();
        meter.Transfer(Guid.Empty, Range, 1);
        _ = await Assert.That(Finish(meter, clock).Complete).IsFalse();
    }

    /// <summary>Checks that rotation racing publishers never duplicates or loses an observation.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task RotationPreservesEachObservationOnce()
    {
        var clock = new FakeTimeProvider();
        var meter = Start(clock);
        Success(meter);
        clock.Advance(TimeSpan.FromSeconds(10));
        var start = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var first = PublishAsync();
        var second = PublishAsync();
        var rotation = RotateAsync();
        start.SetResult();
        var before = await rotation;
        await Task.WhenAll(first, second);
        Success(meter);
        var after = Finish(meter, clock);
        _ = await Assert.That(before.Complete && after.Complete).IsTrue();
        _ = await Assert.That(before.Ended).IsEqualTo(after.Started);
        _ = await Assert.That(before.Rows[0].Completed + after.Rows[0].Completed).IsEqualTo(514L);
        foreach (var window in new[] { before, after })
        {
            var row = window.Rows[0];
            _ = await Assert.That(row.Keys[0].Count).IsEqualTo(row.Completed);
            _ = await Assert.That(row.Histogram[3]).IsEqualTo(row.Completed);
        }

        return;

        async Task PublishAsync()
        {
            await start.Task;
            for (var i = 0; i < 256; i++)
                Success(meter);
        }

        async Task<RangeDemandWindow> RotateAsync()
        {
            await start.Task;
            return meter.Rotate(Policy);
        }
    }

    /// <summary>Checks that eviction follows the victim when two ranges share one group.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task SharedGroupEvictsFromVictimRange()
    {
        var clock = new FakeTimeProvider();
        var meter = Start(clock);
        var victim = new Guid(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 3);
        meter.Applied(Group, Range, 50, false, victim);
        var rows = Finish(meter, clock).Rows;
        _ = await Assert.That(rows.Length).IsEqualTo(2);
        _ = await Assert.That(rows[0].Range).IsEqualTo(Range);
        _ = await Assert.That(rows[0].ReplicaWrites).IsEqualTo(1L);
        _ = await Assert.That(rows[0].Evictions).IsEqualTo(0L);
        _ = await Assert.That(rows[1].Range).IsEqualTo(victim);
        _ = await Assert.That(rows[1].ReplicaWrites).IsEqualTo(0L);
        _ = await Assert.That(rows[1].Evictions).IsEqualTo(1L);
    }

    private static RangeDemandWindow Replay((ulong Hash, bool Write, int Latency, RangeClientOutcome Outcome)[] trace)
    {
        var clock = new FakeTimeProvider();
        var meter = Start(clock);
        meter.Transfer(Range, Range, 300);
        foreach (var (hash, write, latency, outcome) in trace)
            meter.Client(Group, Range, hash, write, 10, (latency, 2), outcome);
        meter.Applied(Group, Range, 60, true, null, 10);
        meter.Applied(Group, Range, 70, false, Range, 11);
        meter.Transfer(Group, Range, 500, 120);
        return Finish(meter, clock);
    }

    private static RangeTelemetry Start(FakeTimeProvider clock)
    {
        var meter = new RangeTelemetry(clock);
        _ = meter.Rotate(Policy);
        return meter;
    }

    private static RangeDemandWindow Finish(RangeTelemetry meter, FakeTimeProvider clock)
    {
        clock.Advance(TimeSpan.FromSeconds(10));
        return meter.Rotate(Policy);
    }

    private static void Success(RangeTelemetry meter) =>
        meter.Client(Group, Range, 1, false, 10, (3, 1), RangeClientOutcome.Success);
}
