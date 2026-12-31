using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Storage;
using Squirix.Server.Storage.Journaling.Ready;
using Squirix.Server.Storage.Manifest;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Persistence.Journaling;

/// <summary>Checks independence of concurrent WAL durability fences.</summary>
[Immutable]
public sealed class JournalCheckpointAckOwnershipTests : IsolatedStorageTestBase
{
    /// <summary>Cancelling one fence cannot release another while an admitted block is pending.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task CanceledFenceLeavesOtherFencePending(CancellationToken cancellationToken)
    {
        var options = new PersistenceOptions
        {
            DataDir = Dir,
            JournalMaxSegmentMb = 4,
        };

        using var manifestStore = new Ledger(options, NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance);
        await using var journal = await WalTestJournal.OpenAsync(options, manifestStore, TimeProvider.System, cancellationToken);
        await journal.WaitForStartupAsync(cancellationToken);
        var pending = await journal.ReadyQueue.TakeAsync(0, 64, cancellationToken);
        using var stop = new CancellationTokenSource();
        try
        {
            var first = AsSingleUseTaskAsync(journal.AwaitDurabilityCommitAsync(stop.Token));
            var second = AsSingleUseTaskAsync(journal.AwaitDurabilityCommitAsync(cancellationToken));
            await stop.CancelAsync();
            _ = await NodeAsyncAssert.ThrowsAnyAsync<OperationCanceledException>(first, TimeSpan.FromSeconds(30), TimeProvider.System, cancellationToken);
            _ = await Assert.That(second.IsCompleted).IsFalse();
            pending.Abort();
            await second.WaitAsync(TimeSpan.FromSeconds(30), TimeProvider.System, cancellationToken);
        }
        finally
        {
            if (pending.IsTaken)
                pending.Abort();
        }
    }

    /// <summary>Failure drains exactly the still-owned completions, including a late publication after the sweep.</summary>
    /// <param name="completed">Number of slots completed before failure.</param>
    [Test]
    [Arguments(0)]
    [Arguments(1)]
    [Arguments(2)]
    public async Task DrainOnlyOwnedCompletions(int completed)
    {
        var window = new WalApplyWindow(3, 0);
        var first = new TaskCompletionSource<ulong>(TaskCreationOptions.RunContinuationsAsynchronously);
        var second = new TaskCompletionSource<ulong>(TaskCreationOptions.RunContinuationsAsynchronously);
        var one = window.Track(first, 1);
        var two = window.Track(second, 1);
        _ = await Assert.That(one).IsNotEqualTo(two);
        if (completed > 0)
        {
            window.Untrack(one);
            first.SetResult(1);
        }

        if (completed > 1)
        {
            window.Untrack(two);
            second.SetResult(2);
        }

        var failure = new IOException("sync failure");
        _ = await Assert.That(window.ReleaseWaiters(failure)).IsEqualTo(2 - completed);
        _ = await Assert.That(window.ReleaseWaiters(new TimeoutException())).IsEqualTo(0);
        await AssertOutcomeAsync(first.Task, 1, completed > 0, failure);
        await AssertOutcomeAsync(second.Task, 2, completed > 1, failure);
        var late = new TaskCompletionSource<ulong>(TaskCreationOptions.RunContinuationsAsynchronously);
        var slot = window.Track(late, 1);
        _ = await Assert.That(late.Task.Exception?.InnerException).IsSameReferenceAs(failure);
        window.Untrack(slot);
    }

    /// <summary>Reusing a released slot never transfers the old completion to the new owner.</summary>
    [Test]
    public async Task ReusedSlotHasIndependentOutcome()
    {
        var window = new WalApplyWindow(1, 0);
        var first = new TaskCompletionSource<ulong>(TaskCreationOptions.RunContinuationsAsynchronously);
        var second = new TaskCompletionSource<ulong>(TaskCreationOptions.RunContinuationsAsynchronously);
        var slot = window.Track(first, 0);
        window.Untrack(slot);
        _ = await Assert.That(window.Track(second, 0)).IsEqualTo(slot);
        first.SetResult(1);
        _ = await Assert.That(second.Task.IsCompleted).IsFalse();
        var failure = new TimeoutException();
        _ = await Assert.That(window.ReleaseWaiters(failure)).IsEqualTo(1);
        _ = await Assert.That(second.Task.Exception?.InnerException).IsSameReferenceAs(failure);
        _ = await Assert.That(await first.Task).IsEqualTo(1UL);
        window.Untrack(slot);
    }

    private static async Task AssertOutcomeAsync(Task<ulong> task, ulong sequence, bool completed, Exception failure)
    {
        _ = await Assert.That(task.IsCompletedSuccessfully).IsEqualTo(completed);
        if (completed)
            _ = await Assert.That(await task).IsEqualTo(sequence);
        else
            _ = await Assert.That(task.Exception?.InnerException).IsSameReferenceAs(failure);
    }

    private static Task AsSingleUseTaskAsync(ValueTask valueTask) => valueTask.AsTask();
}
