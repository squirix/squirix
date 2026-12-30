using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Errors;
using Squirix.Server.Node.App;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.App;

/// <summary>A snapshot cut stops admitting grouped writers while it drains the admitted ones, so sustained writes cannot starve it.</summary>
[Immutable]
public sealed class DurableMutationCutAdmissionTests : IsolatedStorageTestBase
{
    private static readonly string KeyA = CacheKey.Default("a").ToString();

    private static readonly string KeyB = CacheKey.Default("b").ToString();

    private static readonly TimeSpan StallTimeout = TimeSpan.FromSeconds(10);

    /// <summary>A producer outside the mutation lock cannot enter until capture releases its admission pause.</summary>
    /// <param name="cancellationToken">Test cancellation.</param>
    [Test]
    public async Task AdmissionClosedThroughoutCapture(CancellationToken cancellationToken)
    {
        await using var journal = await CreateWarmJournalAsync(cancellationToken);
        var gate = journal.Journal.InFlightApplyGate;
        var closed = await journal.Journal.ExecuteSnapshotCutAsync(
            gate,
            static (admission, _, _) =>
            {
                var entered = admission.TryEnter();
                if (entered)
                    admission.Exit();

                return ValueTask.FromResult(!entered);
            },
            static (admission, _, paused, _) =>
            {
                var entered = admission.TryEnter();
                if (entered)
                    admission.Exit();

                return ValueTask.FromResult(paused && entered);
            },
            cancellationToken);
        _ = await Assert.That(closed).IsTrue();
        _ = await Assert.That(gate.Pending).IsEqualTo(0);
    }

    /// <summary>A cut cancelled while it drains reopens admission, so writers are admitted again.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task CancelledCutReopensAdmission(CancellationToken cancellationToken)
    {
        await using var journal = await CreateWarmJournalAsync(cancellationToken);
        var memory = new AppliedKeys();
        var executor = WalTestJournal.Executor(journal.Journal);
        using var cutCancellation = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        journal.Writer.Flush.Arm();
        bool admittedAfterCancel;
        try
        {
            var first = memory.PutAsync(executor, journal.Journal, "a", cancellationToken);
            await journal.Writer.Flush.Entered.WaitAsync(StallTimeout, TimeProvider.System, cancellationToken);
            var cutTask = journal.Journal.ExecuteSnapshotCutAsync(
                0,
                static (_, sequence, _) => new ValueTask<ulong>(sequence),
                static (_, _, barrier, _) => new ValueTask<ulong>(barrier),
                cutCancellation.Token).AsTask();
            await cutCancellation.CancelAsync();
            _ = await NodeAsyncAssert.ThrowsAnyAsync<OperationCanceledException>(cutTask, StallTimeout, TimeProvider.System, cancellationToken);
            admittedAfterCancel = journal.Journal.InFlightApplyGate.TryEnter();
            if (admittedAfterCancel)
                journal.Journal.InFlightApplyGate.Exit();

            journal.Writer.Flush.Release();
            _ = await first.WaitAsync(StallTimeout, TimeProvider.System, cancellationToken);
        }
        finally
        {
            journal.Writer.ReleaseAll();
        }

        _ = await Assert.That(admittedAfterCancel).IsTrue();
        _ = await Assert.That(journal.Journal.InFlightApplyGate.HasPending).IsFalse();
    }

    /// <summary>
    /// A writer that arrives after the cut requested admission is refused until the cut captured: at capture the last allocated frame is
    /// the writer admitted before the cut, it is applied, and the late writer's frame lies above it.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task CutRefusesLateWritersUntilCapture(CancellationToken cancellationToken)
    {
        await using var journal = await CreateWarmJournalAsync(cancellationToken);
        var memory = new AppliedKeys();
        var executor = WalTestJournal.Executor(journal.Journal);
        journal.Writer.Flush.Arm();
        bool lateWriterPending;
        bool lateWriterAllocated;
        (ulong Watermark, ulong LastAllocated, string AppliedAtCapture, bool Pending) cut;
        try
        {
            var first = memory.PutAsync(executor, journal.Journal, "a", cancellationToken);
            await journal.Writer.Flush.Entered.WaitAsync(StallTimeout, TimeProvider.System, cancellationToken);
            var cutTask = journal.Journal.ExecuteSnapshotCutAsync(
                (Memory: memory, journal.Journal),
                static (s, sequence, _) =>
                    new ValueTask<(ulong, ulong, string, bool)>((sequence, s.Journal.NextSequence - 1UL, s.Memory.Snapshot, s.Journal.InFlightApplyGate.HasPending)),
                static (_, _, barrier, _) => new ValueTask<(ulong Watermark, ulong LastAllocated, string AppliedAtCapture, bool Pending)>(barrier),
                cancellationToken).AsTask();
            var allocatedBefore = journal.Journal.NextSequence;
            var second = memory.PutAsync(executor, journal.Journal, "b", cancellationToken);
            lateWriterPending = await PendingProbe.StaysPendingAsync(second);
            lateWriterAllocated = journal.Journal.NextSequence != allocatedBefore;
            journal.Writer.Flush.Release();
            _ = await first.WaitAsync(StallTimeout, TimeProvider.System, cancellationToken);
            cut = await cutTask.WaitAsync(StallTimeout, TimeProvider.System, cancellationToken);
            _ = await second.WaitAsync(StallTimeout, TimeProvider.System, cancellationToken);
        }
        finally
        {
            journal.Writer.ReleaseAll();
        }

        await journal.ShutdownAsync();
        var sequences = journal.ReadPutSequences(cancellationToken);

        _ = await Assert.That(lateWriterPending).IsTrue();
        _ = await Assert.That(lateWriterAllocated).IsFalse();
        _ = await Assert.That(cut.Watermark).IsEqualTo(sequences[KeyA]);
        _ = await Assert.That(cut.LastAllocated).IsEqualTo(sequences[KeyA]);
        _ = await Assert.That(sequences[KeyB]).IsGreaterThan(cut.LastAllocated);
        _ = await Assert.That(cut.AppliedAtCapture).IsEqualTo(KeyA);
        _ = await Assert.That(cut.Pending).IsFalse();
        _ = await Assert.That(memory.Snapshot).IsEqualTo(StallableJournal.Describe([KeyA, KeyB]));
    }

    /// <summary>
    /// Shutdown while a cut drains an in-flight writer and another writer waits for admission: the cut fails and reopens admission, the
    /// waiting writer fails without appending, and no in-flight apply or key lock is left behind.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ShutdownFailsCutAndWaitingWriters(CancellationToken cancellationToken)
    {
        await using var journal = await StallableJournal.CreateAsync(Dir, true, TimeSpan.FromMilliseconds(250), NullLogger.Instance, cancellationToken);
        await journal.Journal.AppendPutUnderGateAsync(CacheKey.Default("w"), JournalEntryPayloadKit.EncodePut("w"), cancellationToken);
        await journal.Journal.AwaitDurabilityCommitAsync(cancellationToken);
        var memory = new AppliedKeys();
        var executor = WalTestJournal.Executor(journal.Journal);
        journal.Writer.Flush.Arm();
        Exception cutError;
        Exception waitingError;
        try
        {
            var first = memory.PutAsync(executor, journal.Journal, "a", cancellationToken);
            await journal.Writer.Flush.Entered.WaitAsync(StallTimeout, TimeProvider.System, cancellationToken);
            var cutTask = journal.Journal.ExecuteSnapshotCutAsync(
                0,
                static (_, sequence, _) => new ValueTask<ulong>(sequence),
                static (_, _, barrier, _) => new ValueTask<ulong>(barrier),
                cancellationToken).AsTask();
            var allocatedBefore = journal.Journal.NextSequence;
            var second = memory.PutAsync(executor, journal.Journal, "b", cancellationToken);
            _ = await Assert.That(await PendingProbe.StaysPendingAsync(second)).IsTrue();
            _ = await Assert.That(journal.Journal.NextSequence).IsEqualTo(allocatedBefore);

            _ = await NodeAsyncAssert.ThrowsAsync<TimeoutException>(journal.StopStalledAsync(), StallTimeout, TimeProvider.System, cancellationToken);
            _ = await NodeAsyncAssert.ThrowsAsync<SquirixException>(first, StallTimeout, TimeProvider.System, cancellationToken);
            cutError = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException>(cutTask, StallTimeout, TimeProvider.System, cancellationToken);
            waitingError = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException>(second, StallTimeout, TimeProvider.System, cancellationToken);
        }
        finally
        {
            await journal.ReclaimLeakedAsync(StallTimeout);
        }

        _ = await Assert.That(cutError.InnerException).IsTypeOf<TimeoutException>().Because(cutError.ToString());
        _ = await Assert.That(waitingError.InnerException).IsTypeOf<ObjectDisposedException>().Because(waitingError.ToString());
        _ = await Assert.That(journal.Journal.InFlightApplyGate.HasPending).IsFalse();
        _ = await Assert.That(executor.HeldKeyCount).IsEqualTo(0);
        _ = await Assert.That(journal.ReadStampedPuts(cancellationToken)).IsEqualTo(StallableJournal.Describe([KeyA, CacheKey.Default("w").ToString()]));
        _ = await Assert.That(memory.Snapshot).IsEmpty();
    }

    /// <summary>An append that fails with an unexpected exception before its frame is enqueued leaves no in-flight apply, so a later cut completes and writers are admitted.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task UnexpectedAppendFailureReleasesAdmission(CancellationToken cancellationToken)
    {
        await using var journal = await CreateWarmJournalAsync(cancellationToken);
        var executor = WalTestJournal.Executor(journal.Journal);

        var failing = executor.ExecuteAsync(
            CacheKey.Default("a"),
            static (_, _) => new ValueTask<DurableMutationCondition<int>>(DurableMutationCondition<int>.Apply()),
            new DurableMutationPipeline<int, int>(
                0,
                static (_, _, _) => ValueTask.FromException(new NotSupportedException("encode failed")),
                static (_, _) => ValueTask.FromResult(1)),
            cancellationToken).AsTask();
        _ = await NodeAsyncAssert.ThrowsAsync<NotSupportedException>(failing, StallTimeout, TimeProvider.System, cancellationToken);

        var watermark = await journal.Journal.ExecuteSnapshotCutAsync(
            0,
            static (_, sequence, _) => new ValueTask<ulong>(sequence),
            static (_, _, barrier, _) => new ValueTask<ulong>(barrier),
            cancellationToken).AsTask().WaitAsync(StallTimeout, TimeProvider.System, cancellationToken);
        var admitted = journal.Journal.InFlightApplyGate.TryEnter();
        if (admitted)
            journal.Journal.InFlightApplyGate.Exit();

        _ = await Assert.That(watermark).IsGreaterThan(0UL);
        _ = await Assert.That(admitted).IsTrue();
        _ = await Assert.That(journal.Journal.InFlightApplyGate.HasPending).IsFalse();
    }

    /// <summary>Creates a group commit journal whose segment header and a first frame are already durable.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    /// <returns>The started journal.</returns>
    private async Task<StallableJournal> CreateWarmJournalAsync(CancellationToken cancellationToken)
    {
        var journal = await StallableJournal.CreateAsync(Dir, true, cancellationToken);
        try
        {
            await journal.Journal.AppendPutUnderGateAsync(CacheKey.Default("w"), JournalEntryPayloadKit.EncodePut("w"), cancellationToken);
            await journal.Journal.AwaitDurabilityCommitAsync(cancellationToken);
            return journal;
        }
        catch
        {
            await journal.DisposeAsync();
            throw;
        }
    }
}
