using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.TestKit;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Persistence.Journaling;

/// <summary>A snapshot cut covers admitted mutations and leaves later work outside the captured prefix.</summary>
[Immutable]
public sealed class JournalSnapshotCutStallTests : IsolatedStorageTestBase
{
    private static readonly TimeSpan StallTimeout = TimeSpan.FromSeconds(10);

    /// <summary>A frame appended while the cut waits for its checkpoint ack gets a sequence above the cut's watermark.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task LateFrameSequenceAboveCutWatermark(CancellationToken cancellationToken)
    {
        await using var journal = await StallableJournal.CreateAsync(Dir, false, cancellationToken);
        journal.Writer.Flush.Arm();
        await journal.EnqueueAsync(CacheKey.Default("a"), JournalEntryPayloadKit.EncodePut("a"), cancellationToken);
        await journal.EnqueueAsync(CacheKey.Default("b"), JournalEntryPayloadKit.EncodePut("b"), cancellationToken);
        var cut = journal.Journal.ExecuteSnapshotCutAsync(
            0,
            static (_, sequence, _) => ValueTask.FromResult(sequence),
            static (_, _, sequence, _) => ValueTask.FromResult(sequence),
            cancellationToken).AsTask();
        await journal.Writer.Flush.Entered.WaitAsync(StallTimeout, TimeProvider.System, cancellationToken);

        var mutation = journal.Journal.AppendPutUnderGateAsync(CacheKey.Default("c"), JournalEntryPayloadKit.EncodePut("c"), cancellationToken).AsTask();
        _ = await Assert.That(mutation.IsCompleted).IsFalse();
        journal.Writer.Flush.Release();
        var watermark = await cut.WaitAsync(StallTimeout, TimeProvider.System, cancellationToken);
        await mutation.WaitAsync(StallTimeout, TimeProvider.System, cancellationToken);
        _ = await Assert.That(watermark).IsEqualTo(2UL);
        _ = await Assert.That(journal.Journal.NextSequence).IsEqualTo(4UL);
    }

    /// <summary>A producer waiting for a cut can cancel before admission.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task SnapshotCutAllowsAdmissionCancellation(CancellationToken cancellationToken)
    {
        await using var journal = await StallableJournal.CreateAsync(Dir, false, cancellationToken);
        journal.Writer.Flush.Arm();

        // An unflushed frame makes the cut's checkpoint issue a real fsync, which is what the stall blocks.
        await journal.EnqueueAsync(CacheKey.Default("a"), JournalEntryPayloadKit.EncodePut("a"), cancellationToken);
        var cut = journal.Journal.ExecuteSnapshotCutAsync(
            0,
            static (_, sequence, _) => ValueTask.FromResult(sequence),
            static (_, _, sequence, _) => ValueTask.FromResult(sequence),
            cancellationToken).AsTask();
        await journal.Writer.Flush.Entered.WaitAsync(StallTimeout, TimeProvider.System, cancellationToken);
        _ = await Assert.That(cut.IsCompleted).IsFalse();
        using var cancel = new CancellationTokenSource();
        var mutation = journal.Journal.ReadyQueue.TakeAsync(0, 64, cancel.Token).AsTask();
        _ = await Assert.That(mutation.IsCompleted).IsFalse();
        await cancel.CancelAsync();
        _ = await NodeAsyncAssert.ThrowsAnyAsync<OperationCanceledException>(mutation, StallTimeout, TimeProvider.System, cancellationToken);
        journal.Writer.Flush.Release();
        _ = await Assert.That(await cut.WaitAsync(StallTimeout, TimeProvider.System, cancellationToken)).IsEqualTo(1UL);
    }
}
