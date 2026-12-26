using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.TestKit;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.E2ETests.Cluster;

/// <summary>Checks the common input schedule for placement comparisons without running a workload.</summary>
public sealed class PlacementScheduleTests
{
    /// <summary>Fractional periods retain the exact warm-up and measurement boundaries.</summary>
    [Test]
    public async Task DeadlinesStayOnTheGlobalTimeline()
    {
        var schedule = new PlacementSchedule(3, 4);
        _ = await Assert.That((schedule.Count, schedule.WarmupCount, schedule.Workers)).IsEqualTo((450, 90, 4));
        _ = await Assert.That(schedule.DueTicks(0, 10)).IsEqualTo(0L);
        _ = await Assert.That(schedule.DueTicks(1, 10)).IsEqualTo(4L);
        _ = await Assert.That(schedule.DueTicks(2, 10)).IsEqualTo(7L);
        _ = await Assert.That(schedule.DueTicks(3, 10)).IsEqualTo(10L);
        _ = await Assert.That(schedule.DueTicks(schedule.WarmupCount - 1, 10)).IsEqualTo(297L);
        _ = await Assert.That(schedule.DueTicks(schedule.WarmupCount, 10)).IsEqualTo(300L);
        _ = await Assert.That(schedule.DueTicks(schedule.Count - 1, 10)).IsEqualTo(1497L);
    }

    /// <summary>Each operation covers the full key set regardless of worker striping.</summary>
    /// <param name="workers">Number of parallel request streams.</param>
    [Test]
    [Arguments(1)]
    [Arguments(4)]
    [Arguments(7)]
    public async Task EveryKeyHasOneReadAndOneWrite(int workers)
    {
        var schedule = new PlacementSchedule(100, workers);
        var reads = new int[4096];
        var writes = new int[4096];
        for (var worker = 0; worker < schedule.Workers; worker++)
            for (var index = worker; index < 8192; index += schedule.Workers)
            {
                var counts = schedule.IsWrite(index) ? writes : reads;
                counts[schedule.KeyIndex(index)]++;
            }

        _ = await Assert.That(Array.TrueForAll(reads, static count => count == 1)).IsTrue();
        _ = await Assert.That(Array.TrueForAll(writes, static count => count == 1)).IsTrue();
        _ = await Assert.That(schedule.IsWrite(0)).IsFalse();
        _ = await Assert.That(schedule.IsWrite(1)).IsTrue();
    }

    /// <summary>A Windows lane can rearm after a signal and cancel an outstanding wait.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Timeout(5000)]
    public async Task RearmAndCancelLaneTimer(CancellationToken token)
    {
        if (!OperatingSystem.IsWindows())
            return;

        using var timer = new PlacementTimer();
        await timer.DelayAsync(TimeSpan.FromMilliseconds(1), token);
        await timer.DelayAsync(TimeSpan.FromMilliseconds(2), token);
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(token);
        var pending = timer.DelayAsync(TimeSpan.FromMinutes(1), stop.Token);
        await stop.CancelAsync();
        try
        {
            await pending;
        }
        catch (OperationCanceledException ex) when (ex.CancellationToken == stop.Token)
        {
            token.ThrowIfCancellationRequested();
        }

        _ = await Assert.That(pending.IsCanceled).IsTrue();
    }

    /// <summary>Impossible schedules and out-of-window slots cannot silently wrap.</summary>
    [Test]
    public void RejectsInvalidSlotsAndRates()
    {
        var invalid = NodeExceptionAssert.For<ArgumentOutOfRangeException>();
        _ = invalid.Throws(static () => _ = new PlacementSchedule(0, 1));
        _ = invalid.Throws(static () => _ = new PlacementSchedule(int.MaxValue, 1));
        _ = invalid.Throws(static () => _ = new PlacementSchedule(1, 0));

        var schedule = new PlacementSchedule(100, 1);
        _ = invalid.Throws(schedule, static plan => _ = plan.DueTicks(0, 0));
        _ = invalid.Throws(schedule, static plan => _ = plan.DueTicks(plan.Count, 1));
        _ = invalid.Throws(schedule, static plan => _ = plan.KeyIndex(-1));
        _ = invalid.Throws(schedule, static plan => _ = plan.IsWrite(plan.Count));
    }

    /// <summary>Intermediate multiplication can exceed a signed long even when the deadline fits.</summary>
    [Test]
    public async Task WideProductsKeepExactDeadlines()
    {
        var schedule = new PlacementSchedule(3, 1);
        _ = await Assert.That(schedule.DueTicks(3, long.MaxValue)).IsEqualTo(long.MaxValue);
        _ = NodeExceptionAssert.For<OverflowException>().Throws(schedule, static plan => _ = plan.DueTicks(4, long.MaxValue));
    }
}
