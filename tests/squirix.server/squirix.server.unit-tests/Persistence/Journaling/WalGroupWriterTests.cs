using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Storage.Journaling;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Journaling.Codec;
using Squirix.Server.Storage.Journaling.Read;
using Squirix.Server.Storage.Journaling.Ready;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.UnitTests.Support;
using Squirix.Testing;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Persistence.Journaling;

/// <summary>WAL file boundaries, policy deadlines and terminal outcomes.</summary>
[Immutable]
public sealed class WalGroupWriterTests
{
    /// <summary>Adaptive delay shrinks on isolated arrivals and grows only up to the configured limit.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task Adaptive(CancellationToken token)
    {
        using var dir = new TempDirectory("wal-adaptive");
        var clock = new FakeTimeProvider();
        var queue = Create(clock);
        var window = new WalFlushWindow(8, 512, TimeSpan.FromMilliseconds(8), true);
        using var file = new Device(dir);
        using var owner = new WalGroupWriter(queue, file, file.PathFor, window);
        _ = await Assert.That(owner.Step()).IsEqualTo(Timeout.InfiniteTimeSpan);
        _ = Append(queue, token);
        _ = await Assert.That(owner.Step()).IsEqualTo(TimeSpan.FromMilliseconds(4));
        clock.Advance(TimeSpan.FromMilliseconds(4));
        _ = owner.Step();
        _ = await Assert.That(window.Delay).IsEqualTo(TimeSpan.FromMilliseconds(2));
        for (var i = 0; i < 3; i++)
        {
            _ = Append(queue, token);
            _ = Append(queue, token);
            _ = owner.Step();
            clock.Advance(window.Delay);
            _ = owner.Step();
        }

        _ = await Assert.That(window.Delay).IsEqualTo(TimeSpan.FromMilliseconds(8));
    }

    /// <summary>Out-of-order apply never closes a gap or releases space for a later wrap.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task ApplyGap(CancellationToken token)
    {
        using var dir = new TempDirectory("wal-gap");
        var window = new WalApplyWindow(2, 0);
        var queue = new WalReadyQueue(2, 1, 4096, 4096, 4096, new FakeTimeProvider(), window);
        using var file = new Device(dir);
        using var owner = new WalGroupWriter(queue, file, file.PathFor, new WalFlushWindow(2, 512));
        var first = Append(queue, token);
        _ = await Assert.That(queue.TryTake(1, 64, 1, token, out var second)).IsTrue();
        second!.Publish([new JournalRecord { Operation = JournalOperationKind.Remove, Key = new CacheKey("n", "other") }]);
        var release = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var slow = first.ApplyAsync(
            (entered, release),
            static (state, _) =>
            {
                state.entered.SetResult();
                return new ValueTask<int>(state.release.Task);
            }).AsTask();
        var fast = second.ApplyAsync(2, static (value, _) => ValueTask.FromResult(value)).AsTask();
        _ = await Assert.That(fast.IsCompleted).IsFalse();
        _ = owner.Step();
        await entered.Task.WaitAsync(token);
        _ = await Assert.That(await first.Completion).IsEqualTo(1UL);
        _ = await Assert.That(await second.Completion).IsEqualTo(2UL);
        _ = await Assert.That(owner.WrittenThrough).IsEqualTo(2UL);
        _ = await Assert.That(await fast.WaitAsync(token)).IsEqualTo(2);
        _ = await Assert.That(slow.IsCompleted).IsFalse();
        _ = await Assert.That(owner.DurableThrough).IsEqualTo(2UL);
        _ = await Assert.That(window.Through).IsEqualTo(0UL);
        _ = await Assert.That(window.Available).IsEqualTo(0);
        _ = await Assert.That(queue.TryTake(1, 64, 1, token, out _)).IsFalse();
        var cut = owner.CaptureAsync(
            queue,
            static (q, through, ct) => ValueTask.FromResult((through, q.TryTake(1, 64, 1, ct, out _))),
            token).AsTask();
        _ = await Assert.That(cut.IsCompleted).IsFalse();
        release.SetResult(1);
        _ = await Assert.That(await slow.WaitAsync(token)).IsEqualTo(1);
        _ = await Assert.That(await cut.WaitAsync(token)).IsEqualTo((2UL, false));
        _ = await Assert.That(window.Through).IsEqualTo(2UL);
        _ = await Assert.That(window.Available).IsEqualTo(2);

        _ = await Assert.That(queue.TryTake(0, 60, 2, token, out var next)).IsTrue();
        next!.Publish([Remove(), Remove()]);
        _ = owner.Step();
        _ = await Assert.That(await next.Completion).IsEqualTo(4UL);
        _ = await next.ApplyAsync(4, static (value, _) => ValueTask.FromResult(value));
        _ = await Assert.That(window.Through).IsEqualTo(4UL);
        _ = await Assert.That(queue.MemoryBytes).IsEqualTo(0L);
    }

    /// <summary>Apply failure latches before releasing the drain. A durable gap cannot enter a snapshot.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task ApplyFailure(CancellationToken token)
    {
        using var dir = new TempDirectory("wal-apply-failure");
        var window = new WalApplyWindow(2, 7);
        var queue = new WalReadyQueue(1, 2, 4096, 4096, 4096, new FakeTimeProvider(), window);
        using var file = new Device(dir);
        using var owner = new WalGroupWriter(queue, file, file.PathFor, new WalFlushWindow(2, 512), 7);
        var first = Append(queue, token);
        _ = owner.Step();
        _ = await Assert.That(await first.Completion).IsEqualTo(8UL);
        var cut = owner.CaptureAsync(0, static (_, through, _) => ValueTask.FromResult(through), token).AsTask();
        var apply = first.ApplyAsync(0, static (_, _) => ValueTask.FromException<int>(new IOException("apply"))).AsTask();
        _ = await NodeAsyncAssert.ThrowsAsync<IOException>(apply, TimeSpan.FromSeconds(10), TimeProvider.System, token);
        _ = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException>(cut, TimeSpan.FromSeconds(10), TimeProvider.System, token);
        _ = await Assert.That(queue.Failure).IsTypeOf<IOException>();
        _ = await Assert.That(window.Through).IsEqualTo(7UL);
        _ = await Assert.That(queue.Stopped).IsTrue();
        _ = await Assert.That(window.Available).IsEqualTo(2);
    }

    /// <summary>All refusal paths and stop during a cut return the admission and byte claims.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task ApplyDrain(CancellationToken token)
    {
        using var dir = new TempDirectory("wal-drain");
        var window = new WalApplyWindow(2, 0);
        var queue = new WalReadyQueue(1, 2, 4096, 4096, 4096, new FakeTimeProvider(), window);
        using var file = new Device(dir) { Fault = "sync" };
        using var owner = new WalGroupWriter(queue, file, file.PathFor, new WalFlushWindow(2, 512));
        _ = await Assert.That(queue.TryTake(0, 64, 2, token, out var aborted)).IsTrue();
        aborted!.Abort();
        _ = await Assert.That(window.Available).IsEqualTo(2);
        _ = await Assert.That(queue.TryTake(0, 64, 2, token, out var first)).IsTrue();
        first!.Publish([Remove()]);
        _ = await Assert.That(window.Available).IsEqualTo(1);
        var pause = window.PauseAsync(token).AsTask();
        _ = await Assert.That(queue.TryTake(0, 64, 1, token, out _)).IsFalse();
        queue.Close();
        owner.Run();
        using var held = await pause.WaitAsync(token);
        await FailedAsync(first);
        _ = await Assert.That(window.Through).IsEqualTo(0UL);
        _ = await Assert.That(window.Available).IsEqualTo(2);
        _ = await Assert.That(queue.MemoryBytes).IsEqualTo(0L);
        _ = await Assert.That(queue.DiskBytes).IsEqualTo(0L);
    }

    /// <summary>During sync the next arrival remains outside the sealed range.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task ArrivalDuringSync(CancellationToken token)
    {
        using var dir = new TempDirectory("wal-sync");
        var queue = Create(new FakeTimeProvider());
        using var file = new Device(dir);
        using var owner = new WalGroupWriter(queue, file, file.PathFor, new WalFlushWindow(8, 512));
        var first = Append(queue, token);
        var second = Append(queue, token);
        WalReservation? third = null;
        ulong written = 0;
        ulong durable = 99;
        file.DuringSync = () =>
        {
            written = owner.WrittenThrough;
            durable = owner.DurableThrough;
            third = Append(queue, token);
        };
        _ = owner.Step();
        _ = await Assert.That(written).IsEqualTo(2UL);
        _ = await Assert.That(durable).IsEqualTo(0UL);
        _ = await Assert.That(owner.DurableThrough).IsEqualTo(2UL);
        _ = await Assert.That(await first.Completion).IsEqualTo(1UL);
        _ = await Assert.That(await second.Completion).IsEqualTo(2UL);
        _ = await Assert.That(third!.Completion.IsCompleted).IsFalse();
        _ = await Assert.That(file.Syncs).IsEqualTo(1);
        file.DuringSync = null;
        _ = owner.Step();
        _ = await Assert.That(await third.Completion).IsEqualTo(3UL);
        queue.Close();
        owner.Run();
        _ = await Assert.That(await file.ReplayAsync(1, token)).IsEqualTo(4UL);
    }

    /// <summary>A slow sync must not turn the next ready groups into one sync per request.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task OverdueBacklog(CancellationToken token)
    {
        using var dir = new TempDirectory("wal-overdue");
        var clock = new FakeTimeProvider();
        var queue = Create(clock);
        using var file = new Device(dir);
        using var owner = new WalGroupWriter(queue, file, file.PathFor, new WalFlushWindow(3, 512, TimeSpan.FromMilliseconds(2)));
        _ = Append(queue, token);
        _ = owner.Step();
        clock.Advance(TimeSpan.FromMilliseconds(2));
        file.DuringSync = () =>
        {
            for (var i = 0; i < 5; i++)
                _ = Append(queue, token);
            clock.Advance(TimeSpan.FromMilliseconds(5));
        };
        _ = owner.Step();
        file.DuringSync = null;
        _ = await Assert.That(owner.DurableThrough).IsEqualTo(1UL);
        _ = await Assert.That(owner.Step()).IsEqualTo(TimeSpan.Zero);
        _ = await Assert.That(owner.DurableThrough).IsEqualTo(4UL);
        _ = await Assert.That(owner.Step()).IsEqualTo(TimeSpan.Zero);
        _ = await Assert.That(owner.DurableThrough).IsEqualTo(6UL);
        _ = await Assert.That(file.Syncs).IsEqualTo(3);
    }

    /// <summary>A due deadline wins before the next ready head. Count and byte caps seal early.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task Backlog(CancellationToken token)
    {
        using var dir = new TempDirectory("wal-busy");
        var clock = new FakeTimeProvider();
        var queue = Create(clock);
        using var file = new Device(dir);
        using var owner = new WalGroupWriter(queue, file, file.PathFor, new WalFlushWindow(4, 126, TimeSpan.FromMilliseconds(10)));
        _ = Append(queue, token);
        _ = owner.Step();
        clock.Advance(TimeSpan.FromMilliseconds(10));
        var next = Append(queue, token);
        _ = Append(queue, token);
        _ = Append(queue, token);
        _ = owner.Step();
        _ = await Assert.That(owner.DurableThrough).IsEqualTo(1UL);
        _ = await Assert.That(next.Completion.IsCompleted).IsFalse();
        _ = owner.Step();
        _ = await Assert.That(owner.DurableThrough).IsEqualTo(3UL);
        queue.BeginCut();
        _ = owner.Step();
        _ = await Assert.That(owner.DurableThrough).IsEqualTo(4UL);
        _ = await Assert.That(queue.TryReopen()).IsTrue();
    }

    /// <summary>Faults never promote the unconfirmed suffix. Reopen the exact file left by the writer.</summary>
    /// <param name="fault">Injected device operation.</param>
    /// <param name="recovered">Expected next sequence on disk.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments("partial", 2)]
    [Arguments("sync", 4)]
    [Arguments("roll", 2)]
    [Arguments("close", 4)]
    public async Task Failure(string fault, int recovered, CancellationToken token)
    {
        using var dir = new TempDirectory("wal-failure");
        var queue = Create(new FakeTimeProvider(), string.Equals(fault, "roll", StringComparison.Ordinal) ? 105 : 4096);
        using var file = new Device(dir);
        using var owner = new WalGroupWriter(queue, file, file.PathFor, new WalFlushWindow(2, 512));
        var first = Append(queue, token);
        _ = owner.Step();
        file.Fault = fault;
        var second = Append(queue, token);
        var third = Append(queue, token);
        queue.Close();
        owner.Run();
        _ = await Assert.That(await first.Completion).IsEqualTo(1UL);
        _ = await Assert.That(queue.Failure).IsTypeOf<IOException>();
        _ = await Assert.That(queue.Drained).IsTrue();
        _ = await Assert.That(queue.MemoryBytes).IsEqualTo(0L);
        _ = await Assert.That(owner.DurableThrough).IsEqualTo(string.Equals(fault, "close", StringComparison.Ordinal) ? 3UL : 1UL);
        _ = await Assert.That(owner.WrittenThrough).IsEqualTo(string.Equals(fault, "close", StringComparison.Ordinal) || string.Equals(fault, "sync", StringComparison.Ordinal) ? 3UL : 1UL);
        _ = await Assert.That(await file.ReplayAsync(1, token)).IsEqualTo(Convert.ToUInt64(recovered));
        if (string.Equals(fault, "close", StringComparison.Ordinal))
        {
            _ = await Assert.That(await second.Completion).IsEqualTo(2UL);
            _ = await Assert.That(await third.Completion).IsEqualTo(3UL);
        }
        else
        {
            await FailedAsync(second);
            await FailedAsync(third);
        }
    }

    /// <summary>A count-limited batch rolls without splitting a multi-record block. Oversize writes bypass staging.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task Roll(CancellationToken token)
    {
        using var dir = new TempDirectory("wal-roll");
        var queue = Create(new FakeTimeProvider(), 110);
        using var file = new Device(dir);
        using var owner = new WalGroupWriter(queue, file, file.PathFor, new WalFlushWindow(2, 64, TimeSpan.FromSeconds(1)));
        _ = await Assert.That(queue.TryTake(0, 60, 2, token, out var pair)).IsTrue();
        pair!.Publish([Remove(), Remove()]);
        _ = owner.Step();
        _ = await Assert.That(await pair.Completion).IsEqualTo(2UL);
        var next = Append(queue, token);
        queue.Close();
        owner.Run();
        _ = await Assert.That(await next.Completion).IsEqualTo(3UL);
        _ = await Assert.That(await file.ReplayAsync(1, token)).IsEqualTo(3UL);
        _ = await Assert.That(await file.ReplayAsync(3, token)).IsEqualTo(4UL);
        _ = await Assert.That(queue.DiskBytes).IsEqualTo(163L);
    }

    /// <summary>Failure covers the sealed range, its deferred successor and the rest of the ready queue.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task SharedFailure(CancellationToken token)
    {
        using var dir = new TempDirectory("wal-shared-failure");
        var queue = Create(new FakeTimeProvider());
        using var file = new Device(dir) { Fault = "sync" };
        using var owner = new WalGroupWriter(queue, file, file.PathFor, new WalFlushWindow(8, 130));
        var pending = new WalReservation[7];
        for (var i = 0; i < pending.Length; i++)
            pending[i] = Append(queue, token);

        _ = owner.Step();
        _ = await Assert.That(queue.Stopped).IsTrue();
        owner.Run();
        foreach (var item in pending)
            await FailedAsync(item);

        _ = await Assert.That(queue.Drained).IsTrue();
        _ = await Assert.That(queue.MemoryBytes).IsEqualTo(0L);
        _ = await Assert.That(owner.DurableThrough).IsEqualTo(0UL);
        _ = await Assert.That(owner.WrittenThrough).IsEqualTo(2UL);
        _ = await Assert.That(await file.ReplayAsync(1, token)).IsEqualTo(3UL);
    }

    /// <summary>A notification between arm and park is retained. Stop drains a taken producer.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task WakeAndStop(CancellationToken token)
    {
        using var dir = new TempDirectory("wal-wake");
        var queue = Create(new FakeTimeProvider());
        using var file = new Device(dir);
        using var owner = new WalGroupWriter(queue, file, file.PathFor, new WalFlushWindow(2, 512, TimeSpan.FromSeconds(10)));
        using var wake = new WalWriterWake();
        queue.Arm(wake);
        var first = Append(queue, token);
        _ = await Assert.That(queue.TryTake(0, 64, 1, token, out var pending)).IsTrue();
        await using var thread = ThreadRace.Start(
            (queue, owner, wake),
            static s =>
            {
                s.wake.Wait(Timeout.InfiniteTimeSpan);
                s.owner.Run();
            },
            static s => s.queue.Close(),
            token);
        pending!.Publish([Remove()]);
        _ = await Assert.That(await first.Completion.AsTask().WaitAsync(token)).IsEqualTo(1UL);
        _ = await Assert.That(queue.TryTake(0, 64, 1, token, out var last)).IsTrue();
        queue.Close();
        last!.Publish([Remove()]);
        await thread.Completion.WaitAsync(token);
        _ = await Assert.That(await last.Completion).IsEqualTo(3UL);
        _ = await Assert.That(await pending.Completion).IsEqualTo(2UL);
        _ = await Assert.That(file.Syncs).IsEqualTo(2);
    }

    /// <summary>Wall clock jumps cannot shorten or prolong the first reservation's monotonic deadline.</summary>
    /// <param name="seconds">Wall time adjustment.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(-30)]
    [Arguments(30)]
    public async Task MonotonicDeadline(int seconds, CancellationToken token)
    {
        using var dir = new TempDirectory("wal-wall-step");
        var clock = new WallSteppedClock();
        var queue = Create(clock);
        using var file = new Device(dir);
        using var writer = new WalGroupWriter(queue, file, file.PathFor, new WalFlushWindow(8, 512, TimeSpan.FromMilliseconds(2)));
        var first = Append(queue, token);
        _ = await Assert.That(writer.Step()).IsEqualTo(TimeSpan.FromMilliseconds(2));
        clock.StepWallClock(TimeSpan.FromSeconds(seconds));
        clock.Advance(TimeSpan.FromTicks(19999));
        var second = Append(queue, token);
        _ = await Assert.That(writer.Step()).IsEqualTo(TimeSpan.FromTicks(1));
        _ = await Assert.That(first.Completion.IsCompleted || second.Completion.IsCompleted).IsFalse();
        clock.Advance(TimeSpan.FromTicks(1));
        _ = writer.Step();
        _ = await Assert.That(await first.Completion).IsEqualTo(1UL);
        _ = await Assert.That(await second.Completion).IsEqualTo(2UL);
        _ = await Assert.That(writer.Step()).IsEqualTo(Timeout.InfiniteTimeSpan);
        _ = await Assert.That(file.Syncs).IsEqualTo(1);
    }

    /// <summary>Filling the batch just before, at, or after the timer fires cannot trigger a second flush.</summary>
    /// <param name="ticks">Elapsed monotonic ticks.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(9999)]
    [Arguments(10000)]
    [Arguments(10001)]
    public async Task BatchLimitAtDeadline(int ticks, CancellationToken token)
    {
        using var dir = new TempDirectory("wal-limit-deadline");
        var clock = new FakeTimeProvider();
        var queue = Create(clock);
        using var file = new Device(dir);
        using var writer = new WalGroupWriter(queue, file, file.PathFor, new WalFlushWindow(2, 512, TimeSpan.FromMilliseconds(1)));
        var first = Append(queue, token);
        var second = Append(queue, token);
        clock.Advance(TimeSpan.FromTicks(ticks));
        _ = writer.Step();
        _ = await Assert.That(writer.DurableThrough).IsEqualTo(2UL);
        _ = await Assert.That(await first.Completion).IsEqualTo(1UL);
        _ = await Assert.That(await second.Completion).IsEqualTo(2UL);
        clock.Advance(TimeSpan.FromSeconds(1));
        _ = await Assert.That(writer.Step()).IsEqualTo(Timeout.InfiniteTimeSpan);
        _ = await Assert.That(file.Syncs).IsEqualTo(1);
    }

    /// <summary>Cancellation of an admitted producer never removes its block or faults its peers.</summary>
    /// <param name="duringSync">Cancel after sealing, inside the sync callback.</param>
    /// <param name="index">The canceled producer.</param>
    /// <param name="token">Test cancellation.</param>
    /// <exception cref="InvalidOperationException">The initial reservations do not fit.</exception>
    [Test]
    [Arguments(false, 0)]
    [Arguments(false, 1)]
    [Arguments(false, 2)]
    [Arguments(true, 0)]
    [Arguments(true, 1)]
    [Arguments(true, 2)]
    public async Task CancelAfterAdmission(bool duringSync, int index, CancellationToken token)
    {
        using var dir = new TempDirectory("wal-commit-cancel");
        var queue = Create(new FakeTimeProvider());
        using var file = new Device(dir);
        using var writer = new WalGroupWriter(queue, file, file.PathFor, new WalFlushWindow(3, 512));
        using var source = CancellationTokenSource.CreateLinkedTokenSource(token);
        var items = new WalReservation[3];
        for (var i = 0; i < items.Length; i++)
        {
            var producerToken = i == index ? source.Token : token;
            if (!queue.TryTake(0, 64, 1, producerToken, out var reservation))
                throw new InvalidOperationException("Unexpected admission refusal.");

            items[i] = reservation;
            reservation.Publish([Remove()]);
        }

        if (!duringSync)
            await source.CancelAsync();
        var cancellation = Task.CompletedTask;
        var completedEarly = false;
        file.DuringSync = () =>
        {
            if (duringSync)
                cancellation = source.CancelAsync();
            foreach (var item in items)
                completedEarly |= item.Completion.IsCompleted;
        };
        _ = writer.Step();
        await cancellation;
        _ = await Assert.That(source.IsCancellationRequested).IsTrue();
        _ = await Assert.That(completedEarly).IsFalse();
        _ = await Assert.That(file.Syncs).IsEqualTo(1);
        for (var i = 0; i < items.Length; i++)
            _ = await Assert.That(await items[i].Completion).IsEqualTo(Convert.ToUInt64(i + 1));

        file.DuringSync = null;
        var next = Append(queue, token);
        _ = writer.Step();
        _ = await Assert.That(await next.Completion).IsEqualTo(4UL);
        _ = await Assert.That(queue.Drained).IsTrue();
        _ = await Assert.That(queue.Failure).IsNull();
    }

    /// <summary>Both immediate and delayed sync failures latch before any waiter can admit a replacement.</summary>
    /// <param name="delay">Maximum group wait in milliseconds.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(0)]
    [Arguments(5)]
    public async Task SyncFailureClosesAdmission(int delay, CancellationToken token)
    {
        using var dir = new TempDirectory("wal-commit-failure");
        var clock = new FakeTimeProvider();
        var queue = Create(clock);
        using var file = new Device(dir) { Fault = "sync" };
        using var writer = new WalGroupWriter(queue, file, file.PathFor, new WalFlushWindow(8, 512, TimeSpan.FromMilliseconds(delay)));
        var first = Append(queue, token);
        var second = Append(queue, token);

        var firstResult = CompletionOfAsync(first);
        var secondResult = CompletionOfAsync(second);
        if (delay != 0)
        {
            _ = await Assert.That(writer.Step()).IsEqualTo(TimeSpan.FromMilliseconds(delay));
            _ = await Assert.That(firstResult.IsCompleted || secondResult.IsCompleted).IsFalse();
            clock.Advance(TimeSpan.FromMilliseconds(delay));
        }

        _ = writer.Step();
        _ = await Assert.That(queue.Failure).IsTypeOf<IOException>();
        _ = await Assert.That(queue.TryTake(0, 64, 1, token, out _)).IsFalse();
        _ = await Assert.That(firstResult.Exception?.InnerException).IsSameReferenceAs(queue.Failure);
        _ = await Assert.That(secondResult.Exception?.InnerException).IsSameReferenceAs(queue.Failure);
        _ = await Assert.That(writer.DurableThrough).IsEqualTo(0UL);
        _ = await Assert.That(queue.Outstanding).IsEqualTo(0);
        _ = await Assert.That(queue.MemoryBytes).IsEqualTo(0L);
        return;

        static Task<ulong> CompletionOfAsync(WalReservation item)
        {
            return item.Completion.AsTask();
        }
    }

    /// <summary>Mixed block sizes must charge exactly the bytes replayed on disk, including each new segment header.</summary>
    /// <param name="segmentSize">Segment byte limit.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(256)]
    [Arguments(512)]
    [Arguments(1024)]
    public async Task MixedSizeRollAccounting(int segmentSize, CancellationToken token)
    {
        using var dir = new TempDirectory("wal-roll-accounting");
        var queue = Create(new FakeTimeProvider(), segmentSize);
        using var file = new Device(dir);
        using var writer = new WalGroupWriter(queue, file, file.PathFor, new WalFlushWindow(4, 512));
        var lengths = new List<(ulong First, int Bytes)>();
        var pending = new List<WalReservation>();
        var used = 0;
        for (var i = 0; i < 16; i++)
        {
            var record = Remove();
            record.Key = new CacheKey("n", new string('k', 1 + ((i * 47) % 143)));
            var length = BinaryJournalCodec.PrepareEncode(record).BodyLength;
            _ = await Assert.That(queue.TryTake(0, length, 1, token, out var reservation)).IsTrue();
            reservation!.Publish([record]);
            pending.Add(reservation);
            var bytes = length + WalBlockHeader.Size + WalBlockHeader.TrailerSize;
            if (used == 0 || used + bytes > segmentSize)
            {
                used = WalBlockHeader.Segment.Length;
                lengths.Add((Convert.ToUInt64(i + 1), used));
            }

            used += bytes;
            lengths[^1] = (lengths[^1].First, used);
        }

        queue.Close();
        writer.Run();
        for (var i = 0; i < pending.Count; i++)
            _ = await Assert.That(await pending[i].Completion).IsEqualTo(Convert.ToUInt64(i + 1));

        long total = 0;
        ulong next = 1;
        foreach (var (first, expectedBytes) in lengths)
        {
            _ = await Assert.That(first).IsEqualTo(next);
            var length = new FileInfo(file.PathFor(next)).Length;
            _ = await Assert.That(length).IsEqualTo(expectedBytes);
            _ = await Assert.That(length).IsLessThanOrEqualTo(segmentSize);
            total += length;
            next = await file.ReplayAsync(next, token);
        }

        _ = await Assert.That(next).IsEqualTo(17UL);
        _ = await Assert.That(queue.DiskBytes).IsEqualTo(total);
        _ = await Assert.That(queue.MemoryBytes).IsEqualTo(0L);
    }

    private static WalReservation Append(WalReadyQueue queue, CancellationToken token)
    {
        if (!queue.TryTake(0, 64, 1, token, out var item))
            throw new InvalidOperationException("Admission refused.");

        item.Publish([Remove()]);
        return item;
    }

    private static WalReadyQueue Create(TimeProvider clock, long segment = 4096) => new(1, 16, 65536, 65536, segment, clock);

    private static async Task FailedAsync(WalReservation item)
    {
        var completion = item.Completion.AsTask();
        _ = await Assert.That(completion.IsFaulted).IsTrue();
        _ = await Assert.That(completion.Exception?.InnerException).IsTypeOf<IOException>();
    }

    private static JournalRecord Remove() => new() { Operation = JournalOperationKind.Remove, Key = new CacheKey("n", "k") };

    private sealed class Device : IJournalSegmentWriter
    {
        private readonly IJournalSegmentWriter _inner = JournalSegmentWriterFactory.Create();
        private readonly string _directory;

        internal Device(string directory)
        {
            _directory = directory;
        }

        public long Length => _inner.Length;

        internal Action? DuringSync { get; set; }

        internal string? Fault { get; set; }

        internal int Syncs { get; private set; }

        public void Dispose()
        {
            _inner.Dispose();
            if (string.Equals(Fault, "close", StringComparison.Ordinal))
            {
                Fault = null;
                InjectCloseFailure();
            }
        }

        public void FlushToDisk()
        {
            DuringSync?.Invoke();
            if (string.Equals(Fault, "sync", StringComparison.Ordinal))
                throw new IOException("sync");

            _inner.FlushToDisk();
            Syncs++;
        }

        public void OpenSegment(string path, bool append)
        {
            if (string.Equals(Fault, "roll", StringComparison.Ordinal))
                throw new IOException("roll");

            _inner.OpenSegment(path, append);
        }

        public void Truncate(long length) => _inner.Truncate(length);

        public void Write(ReadOnlySpan<byte> buffer, long fileOffset)
        {
            if (string.Equals(Fault, "partial", StringComparison.Ordinal))
            {
                _inner.Write(buffer[..10], fileOffset);
                throw new IOException("partial");
            }

            _inner.Write(buffer, fileOffset);
        }

        internal string PathFor(ulong first) => Path.Join(_directory, first.ToString(CultureInfo.InvariantCulture));

        internal async Task<ulong> ReplayAsync(ulong first, CancellationToken token)
        {
            await using var input = new MemoryStream(await File.ReadAllBytesAsync(PathFor(first), token), false);
            var groups = new List<JournalRecord[]>();
            return WalBlockScanner.Scan(input, first, true, groups.Add).NextSequence;
        }

        private static void InjectCloseFailure() => throw new IOException("close");
    }
}
