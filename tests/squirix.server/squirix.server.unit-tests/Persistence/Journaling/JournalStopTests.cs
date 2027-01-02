using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Logging;
using Squirix.Server.TestKit;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Persistence.Journaling;

/// <summary>
/// Explicit journal stop: it never throws from disposal, is bounded by its budget, is retryable while the journal thread
/// lives, tears the journal down exactly once, and reports a failed final flush.
/// </summary>
/// <remarks>Run retries that include real disk I/O under the 250 ms stop budget in isolation. Releasing a stall only unblocks the writer.</remarks>
[Immutable]
public sealed class JournalStopTests : IsolatedStorageTestBase
{
    private const int JoinTimedOutEventId = 3013;

    private const int LeakedEventId = 3014;

    private const int QueueCapacity = 4096;

    private const int StopFailedOnDisposeEventId = 3019;

    private static readonly byte[] Payload = JournalEntryPayloadKit.EncodePut("v");

    private static readonly TimeSpan StallTimeout = TimeSpan.FromSeconds(10);

    private static readonly TimeSpan StopBudget = TimeSpan.FromMilliseconds(250);

    /// <summary>A stop racing a disposal tears the journal down once.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ConcurrentStopAndDisposeTearDownOnce(CancellationToken cancellationToken)
    {
        await using var journal = await StallableJournal.CreateAsync(Dir, false, TimeSpan.FromSeconds(5), new EventRecordingLogger(), cancellationToken);
        await journal.Journal.AppendPutAsync(CacheKey.Default("a"), Payload, cancellationToken);

        var stop = journal.Journal.StopAsync().AsTask();
        var dispose = journal.Journal.DisposeAsync().AsTask();
        await Task.WhenAll(stop, dispose).WaitAsync(StallTimeout, TimeProvider.System, cancellationToken);

        _ = await Assert.That(journal.Writer.DisposeCount).IsEqualTo(1);
    }

    /// <summary>Disposal over a stalled flush logs the failure and does not throw; a later stop reports it, and finishes once the stall is released.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [NotInParallel]
    public async Task DisposeOverStalledFlushLogsAndDefers(CancellationToken cancellationToken)
    {
        var log = new EventRecordingLogger();
        await using var journal = await StallableJournal.CreateAsync(Dir, false, StopBudget, log, cancellationToken);
        journal.Writer.Flush.Arm();
        await journal.EnqueueAsync(CacheKey.Default("a"), Payload, cancellationToken);

        await journal.Journal.DisposeAsync().AsTask().WaitAsync(StallTimeout, TimeProvider.System, cancellationToken);
        var logged = log.Find(StopFailedOnDisposeEventId);
        _ = await NodeAsyncAssert.ThrowsAsync<TimeoutException>(journal.Journal.StopAsync().AsTask(), StallTimeout, TimeProvider.System, cancellationToken);
        journal.Writer.Flush.Release();
        await journal.Journal.StopAsync().AsTask().WaitAsync(StallTimeout, TimeProvider.System, cancellationToken);

        _ = await Assert.That(logged?.Level).IsEqualTo(ServerLogLevel.Error);
        _ = await Assert.That(logged?.Cause).IsTypeOf<TimeoutException>();
        _ = await Assert.That(journal.Writer.DisposeCount).IsEqualTo(1);
    }

    /// <summary>A disposal that joins a stop attempt which then fails makes an attempt of its own and finishes the stop quietly.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task DisposeRetriesAfterFailingStop(CancellationToken cancellationToken)
    {
        var log = new EventRecordingLogger();
        await using var journal = await StallableJournal.CreateAsync(Dir, false, StopBudget, log, cancellationToken);
        var key = CacheKey.Default("a");
        journal.Writer.Flush.Arm();
        await journal.EnqueueAsync(key, Payload, cancellationToken);

        var stop = journal.Journal.StopAsync().AsTask();
        var dispose = journal.Journal.DisposeAsync().AsTask();
        _ = await NodeAsyncAssert.ThrowsAsync<TimeoutException>(stop, StallTimeout, TimeProvider.System, cancellationToken);
        journal.Writer.Flush.Release();
        await dispose.WaitAsync(StallTimeout, TimeProvider.System, cancellationToken);

        _ = await Assert.That(log.Count(StopFailedOnDisposeEventId)).IsEqualTo(0);
        _ = await Assert.That(journal.Writer.DisposeCount).IsEqualTo(1);
        _ = await Assert.That(journal.Recover(string.Empty, 0, cancellationToken)).IsEqualTo(key.ToString());
    }

    /// <summary>A stop with a full queue times out without touching the writer, and a retry completes once the queue drains.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    /// <remarks>The drain performs real single-record commits and needs isolation from other disk workloads.</remarks>
    [Test]
    [NotInParallel]
    public async Task FullQueueStopTimesOutThenRetries(CancellationToken cancellationToken)
    {
        var log = new EventRecordingLogger();
        await using var journal = await StallableJournal.CreateAsync(Dir, false, StopBudget, log, cancellationToken);
        journal.Writer.Write.Arm();
        await journal.EnqueueAsync(CacheKey.Default("first"), Payload, cancellationToken);
        await journal.Writer.Write.Entered.WaitAsync(StallTimeout, TimeProvider.System, cancellationToken);
        for (var i = 0; i < QueueCapacity - 1; i++)
            await journal.EnqueueAsync(CacheKey.Default($"k{i}"), Payload, cancellationToken);

        // The blocked writer holds the last credit, so the next producer waits for admission.
        var parked = journal.Journal.AppendPutAsync(CacheKey.Default("parked"), Payload, cancellationToken).AsTask();
        _ = await Assert.That(journal.Journal.ReadyQueue.Outstanding).IsEqualTo(QueueCapacity);
        _ = await Assert.That(parked.IsCompleted).IsFalse();

        _ = await NodeAsyncAssert.ThrowsAsync<TimeoutException>(journal.Journal.StopAsync().AsTask(), StallTimeout, TimeProvider.System, cancellationToken);
        var writerDisposedOnFullQueue = journal.Writer.DisposeCount;
        var timedOutStages = log.Count(JoinTimedOutEventId);
        journal.Writer.Write.Release();

        // Stop closed admission before the writer released the first credit.
        var refusal = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException>(parked, StallTimeout, TimeProvider.System, cancellationToken);
        _ = await Assert.That(refusal.InnerException).IsTypeOf<ObjectDisposedException>();

        // The retry starts only after the drain, so its budget does not depend on how fast the machine writes the full queue.
        await WaitForEmptyQueueAsync(journal, cancellationToken);
        await journal.Journal.StopAsync().AsTask().WaitAsync(StallTimeout, TimeProvider.System, cancellationToken);
        var acknowledged = new List<string> { CacheKey.Default("first").ToString() };
        for (var i = 0; i < QueueCapacity - 1; i++)
            acknowledged.Add(CacheKey.Default($"k{i}").ToString());

        _ = await Assert.That(writerDisposedOnFullQueue).IsEqualTo(0);
        _ = await Assert.That(timedOutStages).IsEqualTo(1);
        _ = await Assert.That(journal.Writer.DisposeCount).IsEqualTo(1);
        _ = await Assert.That(journal.Recover(string.Empty, 0, cancellationToken)).IsEqualTo(StallableJournal.Describe(acknowledged));
    }

    /// <summary>A grace join that succeeds reports no failure and leaves nothing open.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task RecoveredGraceJoinReportsNoFailure(CancellationToken cancellationToken)
    {
        var log = new SignalingLogger(JoinTimedOutEventId);
        await using var journal = await StallableJournal.CreateAsync(Dir, false, TimeSpan.FromMilliseconds(200), TimeSpan.FromSeconds(10), log, cancellationToken);
        journal.Writer.Flush.Arm();
        await journal.EnqueueAsync(CacheKey.Default("a"), Payload, cancellationToken);

        var stop = journal.Journal.StopAsync().AsTask();
        await log.Signaled.WaitAsync(StallTimeout, TimeProvider.System, cancellationToken);
        journal.Writer.Flush.Release();
        await stop.WaitAsync(StallTimeout, TimeProvider.System, cancellationToken);

        _ = await Assert.That(log.Recorded.Count(LeakedEventId)).IsEqualTo(0);
        _ = await Assert.That(journal.Writer.DisposeCount).IsEqualTo(1);
        _ = await Assert.That(journal.Recover(string.Empty, 0, cancellationToken)).IsEqualTo(CacheKey.Default("a").ToString());
    }

    /// <summary>Stopping drains pending writes and a retry with no remaining budget returns the same outcome.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task DrainedJournalAcceptsZeroBudgetRetry(CancellationToken cancellationToken)
    {
        var log = new EventRecordingLogger();

        await using var journal = await StallableJournal.CreateAsync(Dir, false, TimeSpan.FromSeconds(5), log, cancellationToken);
        await journal.Journal.AppendPutAsync(CacheKey.Default("a"), Payload, cancellationToken);
        await journal.EnqueueAsync(CacheKey.Default("b"), Payload, cancellationToken);

        await journal.Journal.StopAsync();
        await journal.Journal.StopAsync(TimeSpan.Zero);

        _ = await Assert.That(journal.Writer.DisposeCount).IsEqualTo(1);
        _ = await Assert.That(journal.Recover(string.Empty, 0, cancellationToken))
                        .IsEqualTo(StallableJournal.Describe([CacheKey.Default("a").ToString(), CacheKey.Default("b").ToString()]));
        _ = await Assert.That(log.Count(JoinTimedOutEventId)).IsEqualTo(0);
        _ = await Assert.That(log.Count(LeakedEventId)).IsEqualTo(0);
    }

    /// <summary>Once the writer exits, a pending apply still consumes the stop budget. A retry succeeds after apply.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task PendingApplyTimesOutAfterWriterExit(CancellationToken cancellationToken)
    {
        var log = new EventRecordingLogger();
        await using var journal = await StallableJournal.CreateAsync(Dir, false, StopBudget, log, cancellationToken);
        journal.Journal.InFlightApplyGate.Enter();
        try
        {
            var stop = journal.Journal.StopAsync().AsTask();
            await journal.Journal.WaitForWriterAsync(StallTimeout, cancellationToken);
            _ = await NodeAsyncAssert.ThrowsAsync<TimeoutException>(stop, StallTimeout, TimeProvider.System, cancellationToken);
            _ = await Assert.That(log.Count(3015)).IsEqualTo(1);
            _ = await Assert.That(log.Count(JoinTimedOutEventId)).IsEqualTo(0);
        }
        finally
        {
            journal.Journal.InFlightApplyGate.Exit();
        }

        await journal.Journal.StopAsync();
        _ = await Assert.That(journal.Writer.DisposeCount).IsEqualTo(1);
    }

    /// <summary>A stop over a stalled flush fails with a timeout and keeps the writer open; a retry after the release finishes the teardown.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [NotInParallel]
    public async Task StalledStopFailsThenRetryCompletes(CancellationToken cancellationToken)
    {
        var log = new EventRecordingLogger();
        await using var journal = await StallableJournal.CreateAsync(Dir, false, StopBudget, log, cancellationToken);
        var key = CacheKey.Default("a");
        journal.Writer.Flush.Arm();
        await journal.EnqueueAsync(key, Payload, cancellationToken);

        _ = await NodeAsyncAssert.ThrowsAsync<TimeoutException>(journal.Journal.StopAsync().AsTask(), StallTimeout, TimeProvider.System, cancellationToken);
        var writerDisposedWhileStalled = journal.Writer.DisposeCount;
        journal.Writer.Flush.Release();
        await journal.Journal.StopAsync().AsTask().WaitAsync(StallTimeout, TimeProvider.System, cancellationToken);

        _ = await Assert.That(writerDisposedWhileStalled).IsEqualTo(0);
        _ = await Assert.That(journal.Writer.DisposeCount).IsEqualTo(1);
        _ = await Assert.That(log.Count(LeakedEventId)).IsEqualTo(1);
        _ = await Assert.That(journal.Recover(string.Empty, 0, cancellationToken)).IsEqualTo(key.ToString());
    }

    /// <summary>Each admitted write owns its shutdown timeout, including a write published after the drain sweep.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [NotInParallel]
    public async Task StopTimeoutIsolatedPerWrite(CancellationToken cancellationToken)
    {
        await using var journal = await StallableJournal.CreateAsync(Dir, false, StopBudget, new EventRecordingLogger(), cancellationToken);
        var queue = journal.Journal.ReadyQueue;
        journal.Writer.Write.Arm();
        var first = await queue.TakeAsync(0, 64, cancellationToken);
        first.PublishRemove(CacheKey.Default("first"));
        await journal.Writer.Write.Entered.WaitAsync(StallTimeout, TimeProvider.System, cancellationToken);
        var second = await queue.TakeAsync(0, 64, cancellationToken);
        second.PublishRemove(CacheKey.Default("second"));
        var late = await queue.TakeAsync(0, 64, cancellationToken);
        try
        {
            var stop = await NodeAsyncAssert.ThrowsAsync<TimeoutException>(journal.StopStalledAsync(), StallTimeout, TimeProvider.System, cancellationToken);
            late.PublishRemove(CacheKey.Default("late"));
            var one = await NodeAsyncAssert.ThrowsAsync<TimeoutException, ulong>(first.Completion, StallTimeout, TimeProvider.System, cancellationToken);
            var two = await NodeAsyncAssert.ThrowsAsync<TimeoutException, ulong>(second.Completion, StallTimeout, TimeProvider.System, cancellationToken);
            var three = await NodeAsyncAssert.ThrowsAsync<TimeoutException, ulong>(late.Completion, StallTimeout, TimeProvider.System, cancellationToken);

            _ = await Assert.That(stop.InnerException).IsAssignableTo<OperationCanceledException>();
            foreach (var error in new[] { one, two, three })
            {
                _ = await Assert.That(error).IsNotSameReferenceAs(stop);
                _ = await Assert.That(error.Message).IsEqualTo(stop.Message);
                _ = await Assert.That(error.InnerException).IsSameReferenceAs(stop.InnerException);
            }

            _ = await Assert.That(one).IsNotSameReferenceAs(two);
            _ = await Assert.That(one).IsNotSameReferenceAs(three);
            _ = await Assert.That(two).IsNotSameReferenceAs(three);
        }
        finally
        {
            if (late.IsTaken)
                late.Abort();
            journal.Writer.Write.Release();
        }

        await journal.Journal.StopAsync().AsTask().WaitAsync(StallTimeout, TimeProvider.System, cancellationToken);
        _ = await Assert.That(queue.Outstanding).IsEqualTo(0);
    }

    /// <summary>A stop after the journal stopped, or was disposed, replays the outcome instead of tearing down again.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task StopAfterSuccessIsIdempotent(CancellationToken cancellationToken)
    {
        await using var journal = await StallableJournal.CreateAsync(Dir, false, TimeSpan.FromSeconds(5), new EventRecordingLogger(), cancellationToken);

        await journal.Journal.StopAsync();
        await journal.Journal.StopAsync(TimeSpan.FromTicks(1));
        await journal.Journal.DisposeAsync();
        await journal.Journal.StopAsync();

        _ = await Assert.That(journal.Writer.DisposeCount).IsEqualTo(1);
    }

    /// <summary>An acknowledged frame whose write is stuck when the budget runs out is still written once the write returns, and the stop succeeds.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task StuckWriteKeepsAcknowledgedFrame(CancellationToken cancellationToken)
    {
        var log = new SignalingLogger(JoinTimedOutEventId);
        await using var journal = await StallableJournal.CreateAsync(Dir, false, TimeSpan.FromMilliseconds(200), TimeSpan.FromSeconds(10), log, cancellationToken);
        var key = CacheKey.Default("a");
        journal.Writer.Write.Arm();
        await journal.EnqueueAsync(key, Payload, cancellationToken);
        await journal.Writer.Write.Entered.WaitAsync(StallTimeout, TimeProvider.System, cancellationToken);

        var stop = journal.Journal.StopAsync().AsTask();
        await log.Signaled.WaitAsync(StallTimeout, TimeProvider.System, cancellationToken);
        journal.Writer.Write.Release();
        await stop.WaitAsync(StallTimeout, TimeProvider.System, cancellationToken);

        _ = await Assert.That(journal.Recover(string.Empty, 0, cancellationToken)).IsEqualTo(key.ToString());
        _ = await Assert.That(log.Recorded.Count(LeakedEventId)).IsEqualTo(0);
        _ = await Assert.That(log.SignaledMessage).Contains("1 accepted appends still queued", StringComparison.Ordinal);
    }

    private static async Task WaitForEmptyQueueAsync(StallableJournal journal, CancellationToken cancellationToken)
    {
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeout.CancelAfter(StallTimeout);
        try
        {
            while (journal.Journal.ReadyQueue.Outstanding != 0)
                await Task.Delay(TimeSpan.FromMilliseconds(1), TimeProvider.System, timeout.Token);
        }
        catch (OperationCanceledException error) when (!cancellationToken.IsCancellationRequested)
        {
            throw new TimeoutException($"Journal drain stalled with {journal.Journal.ReadyQueue.Outstanding} outstanding and {journal.Writer.FlushCount} flushes.", error);
        }
    }

    /// <summary>Records every entry and signals the first one with a watched event id.</summary>
    [ThreadSafe]
    private sealed class SignalingLogger : IServerLogger
    {
        private readonly TaskCompletionSource _signaled = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly int _watchedEventId;
        private string _signaledMessage = string.Empty;

        internal SignalingLogger(int watchedEventId)
        {
            _watchedEventId = watchedEventId;
        }

        /// <summary>Gets the entries logged so far.</summary>
        internal EventRecordingLogger Recorded { get; } = new();

        /// <summary>Gets a task that completes once the watched event was logged.</summary>
        internal Task Signaled => _signaled.Task;

        /// <summary>Gets the formatted message of the watched event, once it was logged.</summary>
        internal string SignaledMessage => Volatile.Read(ref _signaledMessage);

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull => null;

        public bool IsEnabled(ServerLogLevel logLevel) => true;

        public void Log<TState>(ServerLogLevel logLevel, ServerLogEventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            Recorded.Log(logLevel, eventId, state, exception, formatter);
            if (eventId.Id != _watchedEventId)
                return;

            Volatile.Write(ref _signaledMessage, formatter(state, exception));
            _ = _signaled.TrySetResult();
        }
    }
}
