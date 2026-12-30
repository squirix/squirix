using System;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using Squirix.Server.Core;
using Squirix.Server.TestKit;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using Scheduler = Squirix.Server.Node.App.MutationScheduler<int, int>;

namespace Squirix.Server.UnitTests.Node.App;

/// <summary>Controls take, durability, publication and callback delivery independently of the transport.</summary>
public sealed class MutationSchedulerTests
{
    private static readonly CacheKey A = new("cache", "a");
    private static readonly CacheKey B = new("cache", "b");
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(5);

    /// <summary>A parked mutation blocks its conflict domain while a different domain reaches the executor.</summary>
    /// <param name="capacity">Whether every key in a namespace conflicts.</param>
    /// <param name="cancellationToken">Test cancellation.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task IndependentWorkProgresses(bool capacity, CancellationToken cancellationToken)
    {
        var probe = new Probe();
        var scheduler = new Scheduler(1, 3, 12, static _ => 0, probe.Take, TimeProvider.System, capacity);
        using var cancel = new CancellationTokenSource();
        var first = await scheduler.SubmitAsync(A, 1, 4, cancel.Token);
        var active = await probe.NextAsync(1, cancellationToken);
        await cancel.CancelAsync();
        var second = await scheduler.SubmitAsync(capacity ? B : A, 2, 4, cancellationToken);
        var other = await scheduler.SubmitAsync(capacity ? new CacheKey("other", "b") : B, 3, 4, cancellationToken);
        var independent = await probe.NextAsync(3, cancellationToken);
        _ = await Assert.That(scheduler.Inspect(0)).IsEqualTo(new Scheduler.Counts(3, 12, 2, 0, 0));
        _ = await Assert.That(independent.TryComplete(30)).IsTrue();
        _ = await Assert.That(await other.Completion.WaitAsync(cancellationToken)).IsEqualTo(30);
        _ = await Assert.That(second.Completion.IsCompleted).IsFalse();
        _ = await Assert.That(active.TryComplete(10)).IsTrue();
        var next = await probe.NextAsync(2, cancellationToken);
        _ = await Assert.That(next.TryComplete(20)).IsTrue();
        _ = await Assert.That(await first.Completion.WaitAsync(cancellationToken)).IsEqualTo(10);
        _ = await Assert.That(await second.Completion.WaitAsync(cancellationToken)).IsEqualTo(20);
        await VerifyDrainedAsync(scheduler, cancellationToken);
    }

    /// <summary>Removing a waiting producer or a promoted command cannot strand the next key.</summary>
    /// <param name="promoteFirst">Whether space returns before cancellation.</param>
    /// <param name="cancellationToken">Test cancellation.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task CancellationAroundPromotion(bool promoteFirst, CancellationToken cancellationToken)
    {
        var probe = new Probe();
        var scheduler = new Scheduler(1, 3, 8, static _ => 0, probe.Take, TimeProvider.System);
        var first = await scheduler.SubmitAsync(A, 1, 4, cancellationToken);
        var active = await probe.NextAsync(1, cancellationToken);
        var other = await scheduler.SubmitAsync(B, 2, 4, cancellationToken);
        var release = await probe.NextAsync(2, cancellationToken);
        using var cancel = new CancellationTokenSource();
        var waiting = SubmitWaitingAsync(scheduler, A, 3, cancel.Token);
        var successor = scheduler.SubmitAsync(B, 4, 4, cancellationToken).AsTask();
        _ = await Assert.That(scheduler.Inspect(0)).IsEqualTo(new Scheduler.Counts(2, 8, 2, 2, 8));
        if (promoteFirst)
            _ = await Assert.That(release.TryComplete(2)).IsTrue();
        await cancel.CancelAsync();
        if (promoteFirst)
        {
            var ticket = await waiting.WaitAsync(cancellationToken);
            _ = await NodeAsyncAssert.ThrowsAnyAsync<OperationCanceledException>(ticket.Completion, Bound, TimeProvider.System, cancellationToken);
        }
        else
        {
            _ = await NodeAsyncAssert.ThrowsAnyAsync<OperationCanceledException>(waiting, Bound, TimeProvider.System, cancellationToken);
            _ = await Assert.That(release.TryComplete(2)).IsTrue();
        }

        var next = await probe.NextAsync(4, cancellationToken);
        _ = await Assert.That(next.TryComplete(4)).IsTrue();
        _ = await Assert.That(active.TryComplete(1)).IsTrue();
        var last = await successor.WaitAsync(cancellationToken);
        var results = await Task.WhenAll(first.Completion, other.Completion, last.Completion).WaitAsync(cancellationToken);
        _ = await Assert.That(results.AsSpan().SequenceEqual([1, 2, 4])).IsTrue();
        await VerifyDrainedAsync(scheduler, cancellationToken);
    }

    /// <summary>A stale wake cannot publish into a new lane for the same key.</summary>
    /// <param name="cancellationToken">Test cancellation.</param>
    [Test]
    public async Task RecreatedLaneIgnoresLateCompletion(CancellationToken cancellationToken)
    {
        var probe = new Probe();
        var scheduler = new Scheduler(1, 2, 16, static _ => 0, probe.Take, TimeProvider.System);
        var first = await scheduler.SubmitAsync(A, 1, 1, cancellationToken);
        var old = await probe.NextAsync(1, cancellationToken);
        _ = await Assert.That(old.TryFail(new InvalidOperationException("flush"))).IsTrue();
        _ = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException>(first.Completion, Bound, TimeProvider.System, cancellationToken);
        _ = await Assert.That(scheduler.Inspect(0)).IsEqualTo(default(Scheduler.Counts));
        var second = await scheduler.SubmitAsync(A, 2, 1, cancellationToken);
        var current = await probe.NextAsync(2, cancellationToken);
        _ = await Assert.That(old.TryComplete(99)).IsFalse();
        _ = await Assert.That(second.Completion.IsCompleted).IsFalse();
        _ = await Assert.That(scheduler.Inspect(0)).IsEqualTo(new Scheduler.Counts(1, 1, 1, 0, 0));
        _ = await Assert.That(current.TryComplete(2)).IsTrue();
        _ = await Assert.That(await second.Completion.WaitAsync(cancellationToken)).IsEqualTo(2);
        await VerifyDrainedAsync(scheduler, cancellationToken);
    }

    /// <summary>Stop bypasses saturated data queues but waits for an active cut and all admitted commands.</summary>
    /// <param name="cancellationToken">Test cancellation.</param>
    [Test]
    public async Task StopDrainsAcrossShards(CancellationToken cancellationToken)
    {
        var probe = new Probe();
        var scheduler = new Scheduler(2, 1, 8, static key => key == A ? 0 : 1, probe.Take, TimeProvider.System);
        var first = await scheduler.SubmitAsync(A, 1, 1, cancellationToken);
        var other = await scheduler.SubmitAsync(B, 2, 1, cancellationToken);
        var left = await probe.NextAsync(1, cancellationToken);
        var right = await probe.NextAsync(2, cancellationToken);
        var waiting = scheduler.SubmitAsync(A, 3, 1, cancellationToken).AsTask();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var cut = scheduler.BarrierAsync(
            () =>
            {
                entered.SetResult();
                return new ValueTask(release.Task);
            },
            cancellationToken);
        var stop = scheduler.StopAsync();
        _ = await NodeAsyncAssert.ThrowsAsync<ObjectDisposedException>(waiting, Bound, TimeProvider.System, cancellationToken);
        _ = await Assert.That(left.TryComplete(1)).IsTrue();
        _ = await Assert.That(entered.Task.IsCompleted).IsFalse();
        _ = await Assert.That(right.TryComplete(2)).IsTrue();
        await entered.Task.WaitAsync(Bound, TimeProvider.System, cancellationToken);
        _ = await Assert.That(stop.IsCompleted).IsFalse();
        release.SetResult();
        await Task.WhenAll(first.Completion, other.Completion, stop, cut).WaitAsync(Bound, TimeProvider.System, cancellationToken);
        _ = await Assert.That(scheduler.Inspect(1)).IsEqualTo(default(Scheduler.Counts));
        await VerifyDrainedAsync(scheduler, cancellationToken);
    }

    /// <summary>Both the admitted set and waiting producers are bounded. A cancelled cut resumes waiting admission.</summary>
    /// <param name="cancellationToken">Test cancellation.</param>
    [Test]
    public async Task CancelledCutAndFullWaitingQueue(CancellationToken cancellationToken)
    {
        var probe = new Probe();
        var scheduler = new Scheduler(1, 2, 8, static _ => 0, probe.Take, TimeProvider.System);
        var first = await scheduler.SubmitAsync(A, 1, 4, cancellationToken);
        var active = await probe.NextAsync(1, cancellationToken);
        using var cancel = new CancellationTokenSource();
        var cut = scheduler.BarrierAsync(static () => throw new InvalidOperationException("Unexpected cut."), cancel.Token);
        var queued = SubmitWaitingAsync(scheduler, B, 2, cancellationToken);
        var refused = scheduler.SubmitAsync(B, 3, 5, cancellationToken).AsTask();
        _ = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException>(refused, Bound, TimeProvider.System, cancellationToken);
        _ = await Assert.That(scheduler.Inspect(0)).IsEqualTo(new Scheduler.Counts(1, 4, 1, 1, 4));
        await cancel.CancelAsync();
        _ = await NodeAsyncAssert.ThrowsAnyAsync<OperationCanceledException>(cut, Bound, TimeProvider.System, cancellationToken);
        var admitted = await queued.WaitAsync(Bound, TimeProvider.System, cancellationToken);
        var other = await probe.NextAsync(2, cancellationToken);
        _ = await Assert.That(other.TryComplete(2)).IsTrue();
        _ = await Assert.That(active.TryComplete(1)).IsTrue();
        _ = await Assert.That(await first.Completion.WaitAsync(cancellationToken)).IsEqualTo(1);
        _ = await Assert.That(await admitted.Completion.WaitAsync(cancellationToken)).IsEqualTo(2);
        await VerifyDrainedAsync(scheduler, cancellationToken);
    }

    /// <summary>Return the only credit while the producer token is cancelled but its unlink callback has yet to run.</summary>
    /// <param name="cancellationToken">Test cancellation.</param>
    [Test]
    public async Task CreditReturnedInsideCancellation(CancellationToken cancellationToken)
    {
        var probe = new Probe();
        var scheduler = new Scheduler(1, 1, 4, static _ => 0, probe.Take, TimeProvider.System);
        var first = await scheduler.SubmitAsync(A, 1, 4, cancellationToken);
        var active = await probe.NextAsync(1, cancellationToken);
        using var cancel = new CancellationTokenSource();
        var waiting = SubmitWaitingAsync(scheduler, B, 2, cancel.Token);

        // Callbacks run in reverse registration order, so promotion sees cancellation before unlink.
        await using var registration = cancel.Token.Register(() => active.TryComplete(1));
        await cancel.CancelAsync();
        _ = await NodeAsyncAssert.ThrowsAnyAsync<OperationCanceledException>(waiting, Bound, TimeProvider.System, cancellationToken);
        _ = await Assert.That(await first.Completion.WaitAsync(cancellationToken)).IsEqualTo(1);
        var last = await scheduler.SubmitAsync(B, 3, 4, cancellationToken);
        var successor = await probe.NextAsync(3, cancellationToken);
        _ = await Assert.That(successor.TryComplete(3)).IsTrue();
        _ = await Assert.That(await last.Completion.WaitAsync(cancellationToken)).IsEqualTo(3);
        await VerifyDrainedAsync(scheduler, cancellationToken);
    }

    private static Task<Scheduler.Ticket> SubmitWaitingAsync(Scheduler scheduler, CacheKey key, int id, CancellationToken cancellationToken) =>
        scheduler.SubmitAsync(key, id, 4, cancellationToken).AsTask();

    private static async Task VerifyDrainedAsync(Scheduler scheduler, CancellationToken cancellationToken)
    {
        await scheduler.StopAsync().WaitAsync(Bound, TimeProvider.System, cancellationToken);
        _ = await Assert.That(scheduler.Inspect(0)).IsEqualTo(default(Scheduler.Counts));
    }

    private sealed class Probe
    {
        private readonly Channel<Scheduler.IExecution> _taken = Channel.CreateUnbounded<Scheduler.IExecution>();

        internal async Task<Scheduler.IExecution> NextAsync(int expected, CancellationToken cancellationToken)
        {
            var work = await _taken.Reader.ReadAsync(cancellationToken).AsTask().WaitAsync(Bound, TimeProvider.System, cancellationToken);
            _ = await Assert.That(work.Command).IsEqualTo(expected);
            return work;
        }

        internal void Take(Scheduler.IExecution work) => _ = _taken.Writer.TryWrite(work);
    }
}
