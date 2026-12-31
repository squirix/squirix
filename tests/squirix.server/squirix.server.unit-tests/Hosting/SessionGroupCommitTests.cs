using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Adapters.Requests;
using Squirix.Server.Core;
using Squirix.Server.Errors;
using Squirix.Server.Storage.Journaling;
using Squirix.Server.Storage.Journaling.Ready;
using Squirix.Server.TestKit;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Hosting;

/// <summary>Drives the WAL only after both prepared session writes have a chance to publish.</summary>
public sealed class SessionGroupCommitTests : IsolatedStorageTestBase
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(5);
    private static readonly CacheKey A = CacheKey.Default("a");
    private static readonly CacheKey B = CacheKey.Default("b");

    /// <summary>A shared sync cannot release the second effect through a stalled session prefix.</summary>
    /// <param name="fail">Fail the shared sync.</param>
    /// <param name="cancel">Cancel the second call before its decision.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(false, false)]
    [Arguments(true, false)]
    [Arguments(false, true)]
    public async Task SharedSync(bool fail, bool cancel, CancellationToken token)
    {
        await using var journal = await StallableJournal.CreateAsync(Dir, true, token);
        var memory = TestCache.Create<string>(TimeProvider.System);
        var window = new WalApplyWindow(2, 0);
        var queue = new WalReadyQueue(2, 2, 65536, 65536, 8192, TimeProvider.System, window);
        var cache = SessionWal.CreateCache(journal, memory, queue, out var executor);
        using var file = new StallableJournalSegmentWriter();
        using var owner = new WalGroupWriter(queue, file, _ => Path.Join(Dir, "session.wal"), new WalFlushWindow(2, 4096));
        using var head = new SessionWrite(Task.CompletedTask, 1) { PlainSet = A };
        using var tail = new SessionWrite(head.Submitted.Task, 1, head.Submitted) { PlainSet = B };
        var prefix = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var first = SessionWal.SetAsync(cache, A, "first", new CacheRequestContext { Path = "set", Write = head }, token);
        await tail.WaitForPrefixAsync(prefix.Task, B, token).AsTask().WaitAsync(Bound, TimeProvider.System, token);
        _ = await Assert.That(tail.SessionOrder?.Lane).IsEqualTo(1);
        using var cancellation = CancellationTokenSource.CreateLinkedTokenSource(token);
        if (cancel)
            await cancellation.CancelAsync();
        var second = SessionWal.SetAsync(cache, B, "second", new CacheRequestContext { Path = "set", Write = tail }, cancellation.Token);
        _ = await Assert.That(queue.Outstanding).IsEqualTo(cancel ? 1 : 2);
        if (!cancel)
            await cancellation.CancelAsync();

        try
        {
            await SyncAsync(owner, file, fail, cancel ? 1UL : 2UL, token);
            if (fail)
                await CheckFailureAsync(first, second, token);
            else
                await first.WaitAsync(Bound, TimeProvider.System, token);
            _ = await Assert.That(memory.GetEntry(A, token)?.Value).IsEqualTo(fail ? null : "first");
            _ = await Assert.That(memory.GetEntry(B, token)).IsNull();
            _ = await Assert.That(window.Through).IsEqualTo(fail ? 0UL : 1UL);
            _ = await Assert.That(second.IsCompleted).IsEqualTo(fail || cancel);
        }
        finally
        {
            prefix.SetResult();
        }

        if (cancel)
            _ = await NodeAsyncAssert.ThrowsAnyAsync<OperationCanceledException>(second, Bound, TimeProvider.System, token);
        else if (!fail)
            await second.WaitAsync(Bound, TimeProvider.System, token);
        _ = await Assert.That(memory.GetEntry(B, token)?.Value).IsEqualTo(fail || cancel ? null : "second");
        _ = await Assert.That(window.Available).IsEqualTo(2);
        _ = await Assert.That(queue.Outstanding).IsEqualTo(0);
        _ = await Assert.That(queue.MemoryBytes).IsEqualTo(0L);
        _ = await Assert.That(executor.HeldKeyCount).IsEqualTo(0);
    }

    /// <summary>A full session lane must drain the head independently of a waiting or cancelled follower.</summary>
    /// <param name="cancel">Cancel while the only slot is occupied.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task FullLane(bool cancel, CancellationToken token)
    {
        await using var journal = await StallableJournal.CreateAsync(Dir, true, token);
        var memory = TestCache.Create<string>(TimeProvider.System);
        var window = new WalApplyWindow(2, 0);
        var queue = new WalReadyQueue(2, 1, 65536, 65536, 8192, TimeProvider.System, window);
        var cache = SessionWal.CreateCache(journal, memory, queue, out var executor);
        using var file = new StallableJournalSegmentWriter();
        using var owner = new WalGroupWriter(queue, file, _ => Path.Join(Dir, "full.wal"), new WalFlushWindow(2, 4096));
        using var head = new SessionWrite(Task.CompletedTask, 1) { PlainSet = A };
        using var tail = new SessionWrite(head.Submitted.Task, 1, head.Submitted) { PlainSet = B };
        var first = SessionWal.SetAsync(cache, A, "first", new CacheRequestContext { Path = "set", Write = head }, token);
        await tail.WaitForPrefixAsync(first, B, token).AsTask().WaitAsync(Bound, TimeProvider.System, token);
        _ = await Assert.That(tail.SessionOrder?.Lane).IsEqualTo(1);
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(token);
        var second = SessionWal.SetAsync(cache, B, "second", new CacheRequestContext { Path = "set", Write = tail }, stop.Token);
        _ = await Assert.That(second.IsCompleted).IsFalse();
        _ = await Assert.That(queue.Outstanding).IsEqualTo(1);
        if (cancel)
        {
            await stop.CancelAsync();
            _ = await NodeAsyncAssert.ThrowsAnyAsync<OperationCanceledException>(second, Bound, TimeProvider.System, token);
        }

        // Selecting the head frees the lane before sync. Hold admission across this step so
        // the waiting producer cannot refill the slot during the same collection pass.
        var draining = window.PauseAsync(token).AsTask();
        _ = await Assert.That(draining.IsCompleted).IsFalse();
        _ = owner.Step();
        using (await draining.WaitAsync(Bound, TimeProvider.System, token))
        {
            await first.WaitAsync(Bound, TimeProvider.System, token);
            _ = await Assert.That(owner.DurableThrough).IsEqualTo(1UL);
            _ = await Assert.That(memory.GetEntry(A, token)?.Value).IsEqualTo("first");
            _ = await Assert.That(memory.GetEntry(B, token)).IsNull();
            if (!cancel)
                _ = await Assert.That(second.IsCompleted).IsFalse();
        }

        if (!cancel)
        {
            _ = await tail.Submitted.WaitForLaneAsync().WaitAsync(Bound, TimeProvider.System, token);
            _ = owner.Step();
            await second.WaitAsync(Bound, TimeProvider.System, token);
        }

        _ = await Assert.That(memory.GetEntry(B, token)?.Value).IsEqualTo(cancel ? null : "second");
        _ = await Assert.That(window.Through).IsEqualTo(cancel ? 1UL : 2UL);
        _ = await Assert.That((window.Available, queue.Outstanding, queue.MemoryBytes)).IsEqualTo((2, 0, 0L));
        IJournalSegmentWriter segment = file;
        _ = await Assert.That(queue.DiskBytes).IsEqualTo(segment.Length);
        _ = await Assert.That(executor.HeldKeyCount).IsEqualTo(0);
    }

    /// <summary>A reader cannot observe the later key while the first durable apply is paused or failed.</summary>
    /// <param name="fail">Fail the earlier apply after sync.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task StalledApply(bool fail, CancellationToken token)
    {
        var memory = TestCache.Create<string>(TimeProvider.System);
        var window = new WalApplyWindow(2, 0);
        var queue = new WalReadyQueue(1, 2, 4096, 4096, 4096, TimeProvider.System, window);
        using var file = new StallableJournalSegmentWriter();
        using var owner = new WalGroupWriter(queue, file, _ => Path.Join(Dir, "order.wal"), new WalFlushWindow(2, 512));
        var first = await queue.TakeAsync(0, 128, token);
        first.PublishPut(A, JournalEntryPayloadKit.EncodePut("a"));
        var prefix = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var second = await queue.TakeAsync(0, 128, token);
        second.ApplyPredecessor = prefix.Task;
        second.PublishPut(B, JournalEntryPayloadKit.EncodePut("b"));
        _ = owner.Step();
        _ = await Assert.That(owner.DurableThrough).IsEqualTo(2UL);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var earlier = first.ApplyAsync(memory, async (cache, ct) =>
        {
            await release.Task.WaitAsync(ct);
            await cache.InsertRecoveryAsync(A, new NodeCacheEntry<string>("a"), ct);
            return true;
        }).AsTask();
        var later = second.ApplyAsync(memory, static async (cache, ct) =>
        {
            await cache.InsertRecoveryAsync(B, new NodeCacheEntry<string>("b"), ct);
            return true;
        }).AsTask();
        _ = await Assert.That(later.IsCompleted).IsFalse();
        _ = await Assert.That(memory.GetEntry(B, token)).IsNull();
        _ = await Assert.That(window.Through).IsEqualTo(0UL);
        if (fail)
        {
            release.SetException(new IOException("first apply"));
            _ = await NodeAsyncAssert.ThrowsAsync<IOException>(earlier, Bound, TimeProvider.System, token);
            prefix.SetResult();
            _ = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException>(later, Bound, TimeProvider.System, token);
        }
        else
        {
            release.SetResult();
            _ = await earlier.WaitAsync(Bound, TimeProvider.System, token);
            _ = await Assert.That(window.Through).IsEqualTo(1UL);
            prefix.SetResult();
            _ = await later.WaitAsync(Bound, TimeProvider.System, token);
        }

        _ = await Assert.That(window.Through).IsEqualTo(fail ? 0UL : 2UL);
        _ = await Assert.That(window.Available).IsEqualTo(2);
        _ = await Assert.That(memory.GetEntry(A, token)?.Value).IsEqualTo(fail ? null : "a");
        _ = await Assert.That(memory.GetEntry(B, token)?.Value).IsEqualTo(fail ? null : "b");
    }

    /// <summary>Rejected and cancelled links cannot release a later write into an earlier flush.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task NoPublicationKeepsBarrier(CancellationToken token)
    {
        using var rejected = new SessionWrite(Task.CompletedTask, 1);
        using var next = new SessionWrite(rejected.Submitted.Task, 1, rejected.Submitted);
        var prefix = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        rejected.Submitted.SetResult();
        var pending = next.WaitForPrefixAsync(prefix.Task, B, token).AsTask();
        _ = await Assert.That(pending.IsCompleted).IsFalse();
        prefix.SetResult();
        await pending.WaitAsync(Bound, TimeProvider.System, token);
        _ = await Assert.That(next.SessionOrder).IsNull();
    }

    private static async Task CheckFailureAsync(Task first, Task second, CancellationToken token)
    {
        foreach (var task in new[] { first, second })
        {
            var error = await NodeAsyncAssert.ThrowsAsync<SquirixException>(task, Bound, TimeProvider.System, token);
            _ = await Assert.That(error.Code).IsEqualTo(SquirixErrorCode.CommitOutcomeUnknown);
        }
    }

    private static async Task SyncAsync(WalGroupWriter owner, StallableJournalSegmentWriter file, bool fail, ulong records, CancellationToken token)
    {
        file.Flush.Arm();
        await using var writer = ThreadRace.Start((owner, file), static state => _ = state.owner.Step(), static state => state.file.ReleaseAll(), token);
        try
        {
            await file.Flush.Entered.WaitAsync(Bound, TimeProvider.System, token);
            _ = await Assert.That(owner.WrittenThrough).IsEqualTo(records);
            _ = await Assert.That(owner.DurableThrough).IsEqualTo(0UL);
            if (fail)
                file.Flush.ReleaseWithFailure(new IOException("shared session sync failed"));
        }
        finally
        {
            file.Flush.Release();
        }

        await writer.Completion.WaitAsync(Bound, TimeProvider.System, token);
        _ = await Assert.That(file.FlushCount).IsEqualTo(fail ? 0 : 1);
    }
}
