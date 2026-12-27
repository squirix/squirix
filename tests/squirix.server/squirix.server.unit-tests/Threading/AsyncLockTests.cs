using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.TestKit;
using Squirix.Server.Threading;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Threading;

/// <summary>Verifies the async lock hands ownership over in FIFO order and releases every queued waiter on disposal.</summary>
public sealed class AsyncLockTests : ServerUnitTestBase
{
    /// <summary>A queued waiter that is canceled leaves the queue: the holder keeps the lock, and its release frees the lock instead of handing it to the canceled waiter.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task CancelRemovesQueuedWaiter(CancellationToken cancellationToken)
    {
        var asyncLock = new AsyncLock();
        var holder = await asyncLock.LockAsync(cancellationToken);
        using var waiterCancellation = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var waiter = asyncLock.LockAsync(waiterCancellation.Token);

        await waiterCancellation.CancelAsync();

        _ = await NodeAsyncAssert.ThrowsAnyAsync<OperationCanceledException, AsyncLockHolder>(waiter, TimeSpan.FromSeconds(30), TimeProvider.System, cancellationToken);
        _ = await Assert.That(holder.Ownership.Holds(asyncLock)).IsTrue();

        holder.Dispose();

        var next = asyncLock.LockAsync(cancellationToken);
        _ = await Assert.That(next.IsCompletedSuccessfully).IsTrue();
        (await next).Dispose();
        asyncLock.Dispose();
    }

    /// <summary>A default holder compares without throwing.</summary>
    [Test]
    public async Task DefaultHolderEqualsDoesNotThrow()
    {
        var first = default(AsyncLockHolder);
        var second = default(AsyncLockHolder);

        _ = await Assert.That(first.Equals(second)).IsTrue();
    }

    /// <summary>Disposing the lock faults a waiter parked on a token that can never be canceled instead of leaving it parked forever.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task DisposeFaultsWaiterOnNoneToken(CancellationToken cancellationToken)
    {
        var asyncLock = new AsyncLock();
        var holder = await asyncLock.LockAsync(cancellationToken);
        var waiter = asyncLock.LockAsync(CancellationToken.None);
        _ = await Assert.That(waiter.IsCompleted).IsFalse();

        asyncLock.Dispose();

        _ = await Assert.That(waiter.IsFaulted).IsTrue();
        var disposed = await NodeAsyncAssert.ThrowsAsync<ObjectDisposedException, AsyncLockHolder>(waiter, TimeSpan.FromSeconds(30), TimeProvider.System, cancellationToken);
        _ = await Assert.That(disposed.ObjectName).IsEqualTo(nameof(AsyncLock));
        holder.Dispose();
    }

    /// <summary>Disposing the lock while its holder is still out does not revoke the holder: it keeps exclusion and releases without a throw.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task DisposeLeavesCurrentHolderUsable(CancellationToken cancellationToken)
    {
        var asyncLock = new AsyncLock();
        var holder = await asyncLock.LockAsync(cancellationToken);
        var waiter = asyncLock.LockAsync(cancellationToken);

        asyncLock.Dispose();
        asyncLock.Dispose();

        _ = await Assert.That(waiter.IsFaulted).IsTrue();
        _ = await NodeAsyncAssert.ThrowsAsync<ObjectDisposedException, AsyncLockHolder>(waiter, TimeSpan.FromSeconds(30), TimeProvider.System, cancellationToken);
        _ = await NodeAsyncAssert.ThrowsAsync<ObjectDisposedException, AsyncLockHolder>(
            asyncLock.LockAsync(cancellationToken),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);

        holder.Dispose();
        holder.Dispose();
    }

    /// <summary>Disposing the lock wakes a waiter parked on a cancelable token with ObjectDisposedException before the token fires.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task DisposeWakesGateWaiters(CancellationToken cancellationToken)
    {
        var asyncLock = new AsyncLock();
        var holder = await asyncLock.LockAsync(cancellationToken);
        using var waiterCancellation = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var first = asyncLock.LockAsync(waiterCancellation.Token);
        var second = asyncLock.LockAsync(waiterCancellation.Token);
        _ = await Assert.That(first.IsCompleted).IsFalse();

        asyncLock.Dispose();

        _ = await Assert.That(first.IsFaulted).IsTrue();
        _ = await Assert.That(second.IsFaulted).IsTrue();
        _ = await NodeAsyncAssert.ThrowsAsync<ObjectDisposedException, AsyncLockHolder>(first, TimeSpan.FromSeconds(30), TimeProvider.System, cancellationToken);
        _ = await NodeAsyncAssert.ThrowsAsync<ObjectDisposedException, AsyncLockHolder>(second, TimeSpan.FromSeconds(30), TimeProvider.System, cancellationToken);
        holder.Dispose();
    }

    /// <summary>Releasing a holder after its lock was disposed under it (a bounded shutdown gave up waiting) is a no-op instead of a throw.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task HolderReleaseAfterLockDisposeIsSafe(CancellationToken cancellationToken)
    {
        var asyncLock = new AsyncLock();
        var holder = await asyncLock.LockAsync(cancellationToken);
        asyncLock.Dispose();

        holder.Dispose();
    }

    /// <summary>Locking a disposed lock faults with ObjectDisposedException instead of waiting.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task LockAfterDisposeThrowsObjectDisposed(CancellationToken cancellationToken)
    {
        var asyncLock = new AsyncLock();
        asyncLock.Dispose();

        _ = await NodeAsyncAssert.ThrowsAsync<ObjectDisposedException, AsyncLockHolder>(
            asyncLock.LockAsync(cancellationToken),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);
    }

    /// <summary>Releasing the lock hands ownership to queued waiters one at a time in arrival order.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ReleaseHandsOffToNextWaiterFifo(CancellationToken cancellationToken)
    {
        var asyncLock = new AsyncLock();
        var holder = await asyncLock.LockAsync(cancellationToken);
        var first = asyncLock.LockAsync(cancellationToken);
        var second = asyncLock.LockAsync(cancellationToken);
        var third = asyncLock.LockAsync(cancellationToken);

        holder.Dispose();
        var firstHolder = await first;
        _ = await Assert.That(second.IsCompleted).IsFalse();
        _ = await Assert.That(third.IsCompleted).IsFalse();

        firstHolder.Dispose();
        var secondHolder = await second;
        _ = await Assert.That(third.IsCompleted).IsFalse();

        secondHolder.Dispose();
        var thirdHolder = await third;
        _ = await Assert.That(thirdHolder.Ownership.Holds(asyncLock)).IsTrue();

        thirdHolder.Dispose();
        var free = asyncLock.LockAsync(cancellationToken);
        _ = await Assert.That(free.IsCompletedSuccessfully).IsTrue();
        (await free).Dispose();
        asyncLock.Dispose();
    }

    /// <summary>Releasing the lock skips a canceled waiter in the middle of the queue and hands ownership to the next live waiter.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ReleaseSkipsCanceledWaiter(CancellationToken cancellationToken)
    {
        var asyncLock = new AsyncLock();
        var holder = await asyncLock.LockAsync(cancellationToken);
        using var middleCancellation = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var first = asyncLock.LockAsync(cancellationToken);
        var middle = asyncLock.LockAsync(middleCancellation.Token);
        var last = asyncLock.LockAsync(cancellationToken);

        await middleCancellation.CancelAsync();
        _ = await NodeAsyncAssert.ThrowsAnyAsync<OperationCanceledException, AsyncLockHolder>(middle, TimeSpan.FromSeconds(30), TimeProvider.System, cancellationToken);

        holder.Dispose();
        var firstHolder = await first;
        _ = await Assert.That(last.IsCompleted).IsFalse();

        firstHolder.Dispose();
        var lastHolder = await last;
        lastHolder.Dispose();
        asyncLock.Dispose();
    }

    /// <summary>
    /// Disposing a copy of an already released holder does not free the lock from under the holder that took it free next,
    /// so a later acquisition still waits.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task StaleHolderCopyKeepsFreeTakeOwnership(CancellationToken cancellationToken)
    {
        var asyncLock = new AsyncLock();
        var first = await asyncLock.LockAsync(cancellationToken);
        var staleCopy = first;
        first.Dispose();
        var second = await asyncLock.LockAsync(cancellationToken);

        staleCopy.Dispose();
        var thirdWait = asyncLock.LockAsync(cancellationToken);

        _ = await Assert.That(second.Ownership.Holds(asyncLock)).IsTrue();
        _ = await Assert.That(thirdWait.IsCompleted).IsFalse();

        second.Dispose();
        (await thirdWait).Dispose();
        asyncLock.Dispose();
    }

    /// <summary>
    /// Disposing a copy of an already released holder neither hands the lock on nor frees it: the holder that came next keeps
    /// the lock, and the waiter behind it stays queued.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task StaleHolderCopyKeepsSuccessorOwnership(CancellationToken cancellationToken)
    {
        var asyncLock = new AsyncLock();
        var first = await asyncLock.LockAsync(cancellationToken);
        var staleCopy = first;
        var secondWait = asyncLock.LockAsync(cancellationToken);
        var thirdWait = asyncLock.LockAsync(cancellationToken);

        first.Dispose();
        var second = await secondWait;
        staleCopy.Dispose();

        _ = await Assert.That(second.Ownership.Holds(asyncLock)).IsTrue();
        _ = await Assert.That(thirdWait.IsCompleted).IsFalse();

        second.Dispose();
        (await thirdWait).Dispose();
        asyncLock.Dispose();
    }
}
