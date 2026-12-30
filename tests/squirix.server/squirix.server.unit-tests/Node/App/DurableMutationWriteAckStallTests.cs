using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Errors;
using Squirix.Server.Logging;
using Squirix.Server.Node.App;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.App;

/// <summary>Tests mutation outcomes when the WAL stalls or fails before or after publication.</summary>
[Immutable]
public sealed class DurableMutationWriteAckStallTests : IsolatedStorageTestBase
{
    private const int CommitUnknownEventId = 1015;

    private static readonly string KeyA = CacheKey.Default("a").ToString();

    private static readonly string KeyW = CacheKey.Default("w").ToString();

    private static readonly TimeSpan ShutdownBudget = TimeSpan.FromMilliseconds(250);

    private static readonly TimeSpan StallTimeout = TimeSpan.FromSeconds(10);

    /// <summary>Another key enters the journal during a stalled write without either mutation applying before durability.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task OtherKeyQueuesDuringStalledWrite(CancellationToken cancellationToken)
    {
        await using var journal = await CreateWarmJournalAsync(cancellationToken);
        var executor = WalTestJournal.Executor(journal.Journal);
        var memory = new AppliedKeys();
        journal.Writer.Write.Arm();
        var first = memory.PutAsync(executor, "a", cancellationToken);
        Task<int> second;
        try
        {
            await journal.Writer.Write.Entered.WaitAsync(StallTimeout, TimeProvider.System, cancellationToken);
            var before = journal.Journal.NextSequence;
            second = memory.PutAsync(executor, "b", cancellationToken);
            await journal.Journal.WaitUntilAsync(static j => j.ReadyQueue.Outstanding == 2, StallTimeout, TimeProvider.System, cancellationToken);
            _ = await Assert.That(journal.Journal.NextSequence).IsEqualTo(before);
            _ = await Assert.That(first.IsCompleted || second.IsCompleted).IsFalse();
            _ = await Assert.That(memory.Snapshot).IsEmpty();
        }
        finally
        {
            journal.Writer.Write.Release();
        }

        _ = await Task.WhenAll(first, second).WaitAsync(StallTimeout, TimeProvider.System, cancellationToken);
        await journal.ShutdownAsync();
        var keyB = CacheKey.Default("b").ToString();
        _ = await Assert.That(memory.Snapshot).IsEqualTo(StallableJournal.Describe([KeyA, keyB]));
        _ = await Assert.That(journal.Recover(string.Empty, 0, cancellationToken)).IsEqualTo(StallableJournal.Describe([KeyA, keyB, KeyW]));
    }

    /// <summary>Failed sync releases the key and apply credit. Another write to that key observes the latched failure immediately.</summary>
    /// <param name="groupCommit">Whether the journal runs in group commit mode instead of flushing per write.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task PostEnqueueFaultReleasesKey(bool groupCommit, CancellationToken cancellationToken)
    {
        await using var journal = await StallableJournal.CreateAsync(Dir, groupCommit, cancellationToken);
        var memory = new AppliedKeys();
        var executor = WalTestJournal.Executor(journal.Journal);
        var failure = new IOException("WAL sync failed");
        journal.Writer.Flush.Arm();
        var put = memory.PutAsync(executor, "a", cancellationToken);
        await journal.Writer.Flush.Entered.WaitAsync(StallTimeout, TimeProvider.System, cancellationToken);
        journal.Writer.Flush.ReleaseWithFailure(failure);
        var error = await NodeAsyncAssert.ThrowsAsync<SquirixException>(put, StallTimeout, TimeProvider.System, cancellationToken);
        var retry = memory.PutAsync(executor, "a", cancellationToken);
        var refused = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException>(retry, StallTimeout, TimeProvider.System, cancellationToken);

        _ = await Assert.That(error.Code).IsEqualTo(SquirixErrorCode.CommitOutcomeUnknown);
        _ = await Assert.That(refused.InnerException).IsSameReferenceAs(failure);
        _ = await Assert.That(executor.HeldKeyCount).IsEqualTo(0);
        _ = await Assert.That(memory.Snapshot).IsEmpty();
        _ = await Assert.That(journal.Journal.ReadyQueue.Outstanding).IsEqualTo(0);
        _ = await Assert.That(journal.Journal.InFlightApplyGate.HasPending).IsFalse();
    }

    /// <summary>
    /// A failure latched before the frame is enqueued leaves nothing that may become durable: the caller keeps the definite failure, it is
    /// not reported as commit-unknown, and no in-flight apply is left behind.
    /// </summary>
    /// <param name="groupCommit">Whether journal group commit is enabled.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task PreEnqueueFaultStaysDefinite(bool groupCommit, CancellationToken cancellationToken)
    {
        var log = new EventRecordingLogger();
        await using var journal = await StallableJournal.CreateAsync(Dir, groupCommit, cancellationToken);
        var reason = new IOException("journal device lost");

        // Fail after admission but before publication to the writer.
        var put = WalTestJournal.Executor(journal.Journal, log).ExecuteAsync(
            CacheKey.Default("a"),
            static (s, _) =>
            {
                s.Journal.FailJournalPipeline(s.Reason);
                return new ValueTask<DurableMutationCondition<int>>(DurableMutationCondition<int>.Apply());
            },
            new DurableMutationPipeline<(IJournalCoordinator Journal, IOException Reason), int>(
                (journal.Journal, reason),
                static (_, reservation) => reservation.PublishPut(CacheKey.Default("a"), JournalEntryPayloadKit.EncodePut("a")),
                static (_, _) => ValueTask.FromResult(1)),
            cancellationToken).AsTask();
        var error = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException>(put, StallTimeout, TimeProvider.System, cancellationToken);

        _ = await Assert.That(error).IsTypeOf<InvalidOperationException>().Because(error.ToString());
        _ = await Assert.That(error.InnerException).IsSameReferenceAs(reason);
        _ = await Assert.That(log.Find(CommitUnknownEventId)).IsNull();
        _ = await Assert.That(journal.Journal.InFlightApplyGate.HasPending).IsFalse();
    }

    /// <summary>
    /// A frame the journal thread dequeued but could not write yet has its caller faulted commit-unknown by the stop, but the frame stays
    /// accepted: once the write is released it is written and replayed, so an acknowledged frame is never silently lost.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task StopKeepsFrameStalledBeforeWrite(CancellationToken cancellationToken)
    {
        await using var journal = await CreateWarmJournalAsync(cancellationToken);
        var memory = new AppliedKeys();
        journal.Writer.Write.Arm();
        var put = memory.PutAsync(WalTestJournal.Executor(journal.Journal), "a", cancellationToken);
        await journal.Writer.Write.Entered.WaitAsync(StallTimeout, TimeProvider.System, cancellationToken);

        await DisposeOverStuckWriteAsync(journal, put, cancellationToken);
        var replayed = journal.Recover(string.Empty, 0, cancellationToken);

        _ = await Assert.That(memory.Snapshot).IsEmpty();
        _ = await Assert.That(replayed).IsEqualTo(StallableJournal.Describe([KeyA, KeyW]));
    }

    /// <summary>
    /// Disposal that faults the completion of a published WAL record gives the caller the stable commit-unknown contract (gRPC
    /// Unavailable with COMMIT_OUTCOME_UNKNOWN) with the shutdown fault logged as the cause, and leaves no in-flight apply behind.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task WriteAckFaultMapsToUnknown(CancellationToken cancellationToken)
    {
        var log = new EventRecordingLogger();
        await using var journal = await CreateWarmJournalAsync(cancellationToken);
        var memory = new AppliedKeys();
        journal.Writer.Write.Arm();
        var put = memory.PutAsync(WalTestJournal.Executor(journal.Journal, log), "a", cancellationToken);
        await journal.Writer.Write.Entered.WaitAsync(StallTimeout, TimeProvider.System, cancellationToken);

        SquirixException error;
        try
        {
            _ = await NodeAsyncAssert.ThrowsAsync<TimeoutException>(journal.StopStalledAsync(), StallTimeout, TimeProvider.System, cancellationToken);
            error = await NodeAsyncAssert.ThrowsAsync<SquirixException>(put, StallTimeout, TimeProvider.System, cancellationToken);
        }
        finally
        {
            await journal.ReclaimLeakedAsync(StallTimeout);
        }

        var transport = error.ToServerCallException();
        var logged = log.Find(CommitUnknownEventId);

        _ = await Assert.That(error.Code).IsEqualTo(SquirixErrorCode.CommitOutcomeUnknown);
        _ = await Assert.That(transport.StatusCode).IsEqualTo(FrameStatus.Unavailable);
        _ = await Assert.That(transport.Message).IsEqualTo(ServerOpContract.CommitOutcomeUnknownDetail);
        _ = await Assert.That(logged?.Level).IsEqualTo(ServerLogLevel.Warning);
        _ = await Assert.That(logged?.Cause).IsTypeOf<TimeoutException>();
        _ = await Assert.That(journal.Journal.InFlightApplyGate.HasPending).IsFalse();
        _ = await Assert.That(memory.Snapshot).IsEmpty();
    }

    /// <summary>
    /// A frame whose write reached the file before the disk hung is on disk when disposal faults its caller, so a crash at that point
    /// replays it, and the released write keeps it.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task WrittenFrameOutlivesWriteAckFault(CancellationToken cancellationToken)
    {
        await using var journal = await CreateWarmJournalAsync(cancellationToken);
        var memory = new AppliedKeys();
        journal.Writer.AfterWrite.Arm();
        var put = memory.PutAsync(WalTestJournal.Executor(journal.Journal), "a", cancellationToken);
        await journal.Writer.AfterWrite.Entered.WaitAsync(StallTimeout, TimeProvider.System, cancellationToken);

        string crashImage;
        try
        {
            _ = await NodeAsyncAssert.ThrowsAsync<TimeoutException>(journal.StopStalledAsync(), StallTimeout, TimeProvider.System, cancellationToken);
            var error = await NodeAsyncAssert.ThrowsAsync<SquirixException>(put, StallTimeout, TimeProvider.System, cancellationToken);
            _ = await Assert.That(error.Code).IsEqualTo(SquirixErrorCode.CommitOutcomeUnknown);
            crashImage = journal.ReadPutKeys(cancellationToken);
        }
        finally
        {
            await journal.ReclaimLeakedAsync(StallTimeout);
        }

        var replayed = journal.Recover(string.Empty, 0, cancellationToken);

        _ = await Assert.That(crashImage).IsEqualTo(StallableJournal.Describe([KeyA, KeyW]));
        _ = await Assert.That(replayed).IsEqualTo(StallableJournal.Describe([KeyA, KeyW]));
        _ = await Assert.That(memory.Snapshot).IsEmpty();
    }

    /// <summary>Disposes over the stuck write, then releases it and joins the leaked journal thread so the data directory can be replayed.</summary>
    /// <param name="journal">Journal whose segment write is stuck.</param>
    /// <param name="put">Mutation stuck in its WAL completion wait.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    /// <returns>An asynchronous operation.</returns>
    private static async Task DisposeOverStuckWriteAsync(StallableJournal journal, Task<int> put, CancellationToken cancellationToken)
    {
        try
        {
            _ = await NodeAsyncAssert.ThrowsAsync<TimeoutException>(journal.StopStalledAsync(), StallTimeout, TimeProvider.System, cancellationToken);
            _ = await NodeAsyncAssert.ThrowsAsync<SquirixException>(put, StallTimeout, TimeProvider.System, cancellationToken);
        }
        finally
        {
            await journal.ReclaimLeakedAsync(StallTimeout);
        }
    }

    /// <summary>Creates a group commit journal with a short shutdown budget whose segment header and a first frame are already written.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    /// <returns>The started journal.</returns>
    private async Task<StallableJournal> CreateWarmJournalAsync(CancellationToken cancellationToken)
    {
        var journal = await StallableJournal.CreateAsync(Dir, true, ShutdownBudget, NullLogger.Instance, cancellationToken);
        try
        {
            // The first write also writes the segment header: warm up so an armed write stall catches the frame under test.
            await journal.Journal.AppendPutAsync(CacheKey.Default("w"), JournalEntryPayloadKit.EncodePut("w"), cancellationToken);
            return journal;
        }
        catch
        {
            await journal.DisposeAsync();
            throw;
        }
    }
}
