using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Storage;
using Squirix.Server.Storage.Journaling;
using Squirix.Server.Storage.Journaling.Ready;
using Squirix.Server.TestKit;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Persistence.Journaling;

/// <summary>Snapshot admission and stop while the only WAL lane is full.</summary>
[Immutable]
public sealed class WalSnapshotCutTests : IsolatedStorageTestBase
{
    /// <summary>A full lane has a waiter before the cut. Only the admitted record can enter the snapshot.</summary>
    /// <param name="stop">Stop admission during the drain.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task FullLaneCut(bool stop, CancellationToken token)
    {
        var window = new WalApplyWindow(2, 0);
        var queue = new WalReadyQueue(1, 1, 4096, 4096, 4096, TimeProvider.System, window);
        using var file = JournalSegmentWriterFactory.Create();
        using var owner = new WalGroupWriter(queue, file, _ => JournalPaths.BuildSegmentPath(Dir, 1), new WalFlushWindow(2, 512));
        var admitted = await queue.TakeAsync(0, 64, token);
        admitted.PublishRemove(CacheKey.Default("admitted"));
        var waiting = queue.TakeAsync(0, 64, token).AsTask();
        _ = await Assert.That(waiting.IsCompleted).IsFalse();
        _ = await Assert.That(queue.Outstanding).IsEqualTo(1);
        _ = await Assert.That(window.Available).IsEqualTo(1);
        var captures = new List<ulong>();
        var cut = owner.CaptureAsync(captures, CaptureAsync, token).AsTask();
        _ = await Assert.That(cut.IsCompleted).IsFalse();
        if (stop)
        {
            queue.Close();
            _ = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException>(waiting, TimeSpan.FromSeconds(10), TimeProvider.System, token);
        }

        _ = owner.Step();
        _ = await Assert.That(await admitted.Completion).IsEqualTo(1UL);
        _ = await Assert.That(owner.DurableThrough).IsEqualTo(1UL);
        _ = await Assert.That(window.Through).IsEqualTo(0UL);
        _ = await Assert.That(cut.IsCompleted).IsFalse();
        _ = await Assert.That(queue.Drained).IsTrue();
        _ = await Assert.That(queue.TryTake(0, 64, 1, token, out _)).IsFalse();
        _ = await admitted.ApplyAsync(1, static (value, _) => ValueTask.FromResult(value));
        if (stop)
        {
            _ = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException>(cut, TimeSpan.FromSeconds(10), TimeProvider.System, token);
            _ = await Assert.That(captures).IsEmpty();
        }
        else
        {
            _ = await Assert.That(await cut.WaitAsync(TimeSpan.FromSeconds(10), TimeProvider.System, token)).IsEqualTo(1UL);
            var next = await waiting.WaitAsync(TimeSpan.FromSeconds(10), TimeProvider.System, token);
            next.PublishRemove(CacheKey.Default("waiting"));
            _ = owner.Step();
            _ = await Assert.That(await next.Completion).IsEqualTo(2UL);
            _ = await next.ApplyAsync(2, static (value, _) => ValueTask.FromResult(value));
            _ = await Assert.That(captures.Count).IsEqualTo(1);
            _ = await Assert.That(captures[0]).IsEqualTo(1UL);
        }

        await AssertDrainedAsync(owner, queue, window, stop);
        owner.Dispose();
        await AssertReplayAsync(stop, token);
    }

    private static async Task AssertDrainedAsync(WalGroupWriter owner, WalReadyQueue queue, WalApplyWindow window, bool stop)
    {
        var expected = stop ? 1UL : 2UL;
        _ = await Assert.That(window.Through).IsEqualTo(expected);
        _ = await Assert.That(owner.DurableThrough).IsEqualTo(expected);
        _ = await Assert.That(window.Available).IsEqualTo(2);
        _ = await Assert.That(window.Gate.HasPending).IsFalse();
        _ = await Assert.That(queue.MemoryBytes).IsEqualTo(0L);
        _ = await Assert.That(queue.Drained).IsTrue();
    }

    private static ValueTask<ulong> CaptureAsync(List<ulong> seen, ulong through, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        seen.Add(through);
        return ValueTask.FromResult(through);
    }

    private async Task AssertReplayAsync(bool stop, CancellationToken token)
    {
        using var replay = WalTestJournal.Replay(Dir, token).GetEnumerator();
        _ = await Assert.That(replay.MoveNext()).IsTrue();
        _ = await Assert.That(replay.Current.Key).IsEqualTo(CacheKey.Default("admitted"));
        if (!stop)
        {
            _ = await Assert.That(replay.MoveNext()).IsTrue();
            _ = await Assert.That(replay.Current.Key).IsEqualTo(CacheKey.Default("waiting"));
        }

        _ = await Assert.That(replay.MoveNext()).IsFalse();
    }
}
