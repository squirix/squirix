using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Adapters.Requests;
using Squirix.Server.Core;
using Squirix.Server.TestKit;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using Scheduler = Squirix.Server.Node.App.MutationScheduler<Squirix.Server.Adapters.Requests.SessionWrite, bool>;

namespace Squirix.Server.UnitTests.Hosting;

/// <summary>Controls both admission budgets and key ownership independently of socket timing.</summary>
public sealed class SessionWriteTests
{
    private static readonly CacheKey A = CacheKey.Default("a");
    private static readonly CacheKey B = CacheKey.Default("b");
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(5);

    /// <summary>Cancellation at either queue returns credits without releasing the running key.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task CancellationAndOverload(CancellationToken token)
    {
        var scheduler = new Scheduler(1, 2, 2, static _ => 0, SessionWrite.Take, TimeProvider.System);
        using var cancel = new CancellationTokenSource();
        using var pending = new SessionWrite(Task.CompletedTask, 1);
        using var waiting = new SessionWrite(pending.Submitted.Task, 2);
        using var refused = new SessionWrite(Task.CompletedTask, 1);
        using (var first = new SessionWrite(Task.CompletedTask, 1))
        {
            await first.AcquireAsync(scheduler, A, token);
            var queued = pending.AcquireAsync(scheduler, A, cancel.Token).AsTask();
            var blocked = waiting.AcquireAsync(scheduler, B, cancel.Token).AsTask();
            _ = await Assert.That(scheduler.Inspect(0)).IsEqualTo(new Scheduler.Counts(2, 2, 1, 1, 2));
            var failure = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(refused.AcquireAsync(scheduler, A, token).AsTask(), Bound, TimeProvider.System, token);
            _ = await Assert.That(failure.StatusCode).IsEqualTo(FrameStatus.ResourceExhausted);
            await cancel.CancelAsync();
            _ = await NodeAsyncAssert.ThrowsAnyAsync<OperationCanceledException>(queued, Bound, TimeProvider.System, token);
            _ = await NodeAsyncAssert.ThrowsAnyAsync<OperationCanceledException>(blocked, Bound, TimeProvider.System, token);
            _ = await Assert.That(scheduler.Inspect(0)).IsEqualTo(new Scheduler.Counts(1, 1, 1, 0, 0));
        }

        await scheduler.StopAsync().WaitAsync(Bound, TimeProvider.System, token);
        _ = await Assert.That(scheduler.Inspect(0)).IsEqualTo(default(Scheduler.Counts));
    }

    /// <summary>Both session heads can finish while their successors wait on opposite keys.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task OppositeKeyQueues(CancellationToken token)
    {
        var scheduler = new Scheduler(1, 3, 3, static _ => 0, SessionWrite.Take, TimeProvider.System);
        using (var left = new SessionWrite(Task.CompletedTask, 1))
        using (var right = new SessionWrite(Task.CompletedTask, 1))
        {
            Task afterLeft;
            Task afterRight;
            using (var headA = new SessionWrite(Task.CompletedTask, 1))
            using (var headB = new SessionWrite(Task.CompletedTask, 1))
            {
                await headA.AcquireAsync(scheduler, A, token);
                await headB.AcquireAsync(scheduler, B, token);
                afterLeft = left.AcquireAsync(scheduler, B, token).AsTask();
                afterRight = right.AcquireAsync(scheduler, A, token).AsTask();
                _ = await Assert.That(scheduler.Inspect(0)).IsEqualTo(new Scheduler.Counts(3, 3, 2, 1, 1));
            }

            await Task.WhenAll(afterLeft, afterRight).WaitAsync(Bound, TimeProvider.System, token);
            _ = await Assert.That(scheduler.Inspect(0)).IsEqualTo(new Scheduler.Counts(2, 2, 2, 0, 0));
        }

        await scheduler.StopAsync().WaitAsync(Bound, TimeProvider.System, token);
        _ = await Assert.That(scheduler.Inspect(0)).IsEqualTo(default(Scheduler.Counts));
    }
}
