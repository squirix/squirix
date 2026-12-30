using System;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Storage.Journaling;
using Squirix.Server.TestKit;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using ThreadState = System.Threading.ThreadState;

namespace Squirix.Server.UnitTests.Persistence.Journaling;

/// <summary>A wedged ring observes the pipeline failure on its poll slices instead of parking producers forever.</summary>
[Immutable]
public sealed class BoundedJournalRingTests
{
    /// <summary>Reservations do not create a sequence hole or prevent control traffic.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task ReservationLeavesControlSlot(CancellationToken token)
    {
        using var ring = new BoundedJournalRing(2);
        await ring.ReserveAsync(static () => { }, token);
        using var stop = new CancellationTokenSource();
        var blocked = ring.ReserveAsync(static () => { }, stop.Token).AsTask();
        _ = await Assert.That(blocked.IsCompleted).IsFalse();
        var marker = JournalWorkItem.Shutdown();
        await ring.EnqueueAsync(marker, token);
        _ = await Assert.That(ring.TryDequeue(out var head)).IsTrue();
        _ = await Assert.That(head).IsSameReferenceAs(marker);
        await stop.CancelAsync();
        _ = await NodeAsyncAssert.ThrowsAnyAsync<OperationCanceledException>(blocked, TimeSpan.FromSeconds(5), TimeProvider.System, token);
        ring.EndReservation(false);
        await ring.ReserveAsync(static () => { }, token);
        ring.EndReservation(true);
        var item = JournalWorkItem.Append([1], 1);
        ring.PublishReserved(item, null);
        _ = await Assert.That(ring.TryDequeue(out var frame)).IsTrue();
        _ = await Assert.That(frame).IsSameReferenceAs(item);
        await ring.EnqueueAsync(item, token);
        await ring.EnqueueAsync(marker, token);
        _ = await Assert.That(ring.TryDequeue(out _)).IsTrue();
        _ = await Assert.That(ring.TryDequeue(out _)).IsTrue();
    }

    /// <summary>Dequeue clears the ring's reference without waiting for the slot to be reused.</summary>
    [Test]
    public async Task DequeueReleasesSlotReference()
    {
        using var ring = new BoundedJournalRing(1);
        var item = JournalWorkItem.Append([1], 1);
        await ring.EnqueueAsync(item, CancellationToken.None);

        // Inspect the backing reference directly so retention is checked without forcing garbage collection.
        var slots = GetSlots(ring);
        _ = await Assert.That(slots[0]).IsSameReferenceAs(item);

        _ = await Assert.That(ring.TryDequeue(out var dequeued)).IsTrue();
        _ = await Assert.That(dequeued).IsSameReferenceAs(item);
        _ = await Assert.That(slots[0]).IsNull();
    }

    /// <summary>Disposing a ring whose journal thread already ran a deadline wait releases the timer and stays idempotent.</summary>
    [Test]
    public async Task DisposeAfterDeadlineWaitIsSafe()
    {
        var ring = new BoundedJournalRing(4);
        ring.WaitForWork(2, CancellationToken.None);

        ring.Dispose();
        ring.Dispose();

        ring.NotifyWorkAvailable();
        _ = await Assert.That(ring.TryDequeue(out _)).IsFalse();
    }

    /// <summary>A full ring drained completely must accept a full second round: no slot may leak.</summary>
    [Test]
    public async Task EnqueueDequeueKeepsSlots()
    {
        using var ring = new BoundedJournalRing(2);
        using var cancellation = new CancellationTokenSource(TimeSpan.FromSeconds(5));

        await ring.EnqueueAsync(JournalWorkItem.Shutdown(), cancellation.Token);
        await ring.EnqueueAsync(JournalWorkItem.Shutdown(), cancellation.Token);
        _ = await Assert.That(ring.TryDequeue(out var first)).IsTrue();
        _ = await Assert.That(first).IsNotNull();
        _ = await Assert.That(ring.TryDequeue(out var second)).IsTrue();
        _ = await Assert.That(second).IsNotNull();

        // A leaked slot would park one of these enqueues until the bounded token cancels and fails the test.
        await ring.EnqueueAsync(JournalWorkItem.Shutdown(), cancellation.Token);
        await ring.EnqueueAsync(JournalWorkItem.Shutdown(), cancellation.Token);
        _ = await Assert.That(ring.TryDequeue(out var third)).IsTrue();
        _ = await Assert.That(third).IsNotNull();
        _ = await Assert.That(ring.TryDequeue(out var fourth)).IsTrue();
        _ = await Assert.That(fourth).IsNotNull();
        _ = await Assert.That(ring.TryDequeue(out _)).IsFalse();
    }

    /// <summary>A notification during a long deadline wait wakes the waiter long before the deadline.</summary>
    /// <param name="useHighResolutionTimer">Whether the high-resolution timer is allowed.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task NotifyDuringDeadlineWaitWakes(bool useHighResolutionTimer, CancellationToken cancellationToken)
    {
        using var ring = new BoundedJournalRing(4, useHighResolutionTimer);
        using var parked = new ManualResetEventSlim(false);
        var waiterThread = new StrongBox<Thread?>();
        await using var waiter = ThreadRace.Start(
            (Ring: ring, Parked: parked, WaiterThread: waiterThread),
            static s =>
            {
                Volatile.Write(ref s.WaiterThread.Value, Thread.CurrentThread);
                s.Parked.Set();
                s.Ring.WaitForWork(120_000, CancellationToken.None);
            },
            static s => s.Ring.NotifyWorkAvailable(),
            cancellationToken);

        _ = parked.Wait(TimeSpan.FromSeconds(10), cancellationToken);

        // A notification that lands before the wait is kept, so the notify is sent only once the waiter thread is blocked in it.
        await Volatile.Read(ref waiterThread.Value).WaitUntilAsync(static t => IsBlocked(t), TimeSpan.FromSeconds(10), TimeProvider.System, cancellationToken);
        ring.NotifyWorkAvailable();

        await waiter.Completion.WaitAsync(TimeSpan.FromSeconds(10), TimeProvider.System, cancellationToken);
        _ = await Assert.That(waiter.Completion.IsCompletedSuccessfully).IsTrue();
    }

    /// <summary>NotifyWorkAvailable must not surface ObjectDisposedException after the ring is disposed.</summary>
    [Test]
    public async Task NotifySafeAfterDispose()
    {
        var ring = new BoundedJournalRing(4);
        ring.Dispose();

        Exception? thrown = null;
        try
        {
            ring.NotifyWorkAvailable();
        }
        catch (ObjectDisposedException ex)
        {
            thrown = ex;
        }

        _ = await Assert.That(thrown).IsNull();
    }

    /// <summary>A full ring invokes the failure poll on slice expiry and keeps its slot accounting.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task SlicePollObservesPipelineFailure(CancellationToken cancellationToken)
    {
        using var ring = new BoundedJournalRing(1);
        await ring.EnqueueAsync(JournalWorkItem.Shutdown(), CancellationToken.None);

        var probe = new PipelineFailureProbe();
        var thrown = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException>(
            ring.EnqueueAsync(JournalWorkItem.Shutdown(), CancellationToken.None, probe.Throw).AsTask(),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);
        _ = await Assert.That(thrown).IsSameReferenceAs(probe.Reason);

        _ = await Assert.That(ring.TryDequeue(out var filler)).IsTrue();
        _ = await Assert.That(filler).IsNotNull();
        _ = await Assert.That(ring.TryDequeue(out _)).IsFalse();
    }

    /// <summary>Queued work makes the wait return without parking until the deadline.</summary>
    /// <param name="useHighResolutionTimer">Whether the high-resolution timer is allowed.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task WaitForWorkReturnsWhenWorkQueued(bool useHighResolutionTimer)
    {
        using var ring = new BoundedJournalRing(4, useHighResolutionTimer);
        await ring.EnqueueAsync(JournalWorkItem.Shutdown(), CancellationToken.None);

        var started = Stopwatch.GetTimestamp();
        ring.WaitForWork(60_000, CancellationToken.None);

        _ = await Assert.That(Stopwatch.GetElapsedTime(started)).IsLessThan(TimeSpan.FromSeconds(10));
    }

    /// <summary>A zero timeout never parks.</summary>
    /// <param name="useHighResolutionTimer">Whether the high-resolution timer is allowed.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task WaitForWorkZeroTimeoutReturns(bool useHighResolutionTimer)
    {
        using var ring = new BoundedJournalRing(4, useHighResolutionTimer);

        var started = Stopwatch.GetTimestamp();
        ring.WaitForWork(0, CancellationToken.None);

        _ = await Assert.That(Stopwatch.GetElapsedTime(started)).IsLessThan(TimeSpan.FromSeconds(10));
    }

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_slots")]
    private static extern ref JournalWorkItem?[] GetSlots(BoundedJournalRing ring);

    private static bool IsBlocked(Thread? thread) => thread != null && (thread.ThreadState & ThreadState.WaitSleepJoin) == ThreadState.WaitSleepJoin;

    private sealed class PipelineFailureProbe
    {
        internal InvalidOperationException Reason { get; } = new("pipeline failed");

        internal void Throw() => throw Reason;
    }
}
