using System;
using System.Collections.Concurrent;
using System.IO;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Manifest;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using TUnit.Mocks;
using TUnit.Mocks.Arguments;
using TUnit.Mocks.Generated;

namespace Squirix.Server.UnitTests.Persistence.Manifest;

/// <summary>Covers RetentionWorker schedule/rearm and invalid DataDir cleanup paths.</summary>
[Immutable]
public sealed class RetentionWorkerTests : ServerUnitTestBase
{
    /// <summary>Invalid DataDir causes cleanup failure reporting without crashing the worker.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task CleanupWithBadDirRecordsFailure(CancellationToken cancellationToken)
    {
        var outcomes = new ConcurrentQueue<bool>();
        var readiness = IRetentionCleanupReadinessStatus.Mock(MockBehavior.Strict);
        _ = readiness.RecordWriteOutcome(Arg.Any<bool>()).Callback(outcomes.Enqueue);
        var failures = 0;
        var metrics = IManifestRetentionFailureMetrics.Mock(MockBehavior.Strict);
        _ = metrics.RecordDeleteFailure(Arg.Any<string>(), Arg.Any<string>()).Callback((_, _) => Interlocked.Increment(ref failures));
        var context = new RetentionContext("..", null, NullLogger.Instance, metrics.Object);
        var worker = new RetentionWorker(context, readiness.Object, new JournalCapacityResyncSignal());

        worker.ScheduleRetentionCleanup(new State { CurrentJournal = 2, LastSnapshot = new SnapshotRef { Index = 2, CreatedUtc = DateTime.UtcNow } });

        await outcomes.WaitUntilAsync(static o => !o.IsEmpty, cancellationToken);

        _ = await Assert.That(outcomes).Contains(true);
        _ = await Assert.That(Volatile.Read(ref failures) > 0).IsTrue();
    }

    /// <summary>A manifest whose current journal lies below the replay floor deletes nothing: the layout is not trusted.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task PassKeepsAllBelowCurrentFloor(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("retention-worker-floor");
        for (var index = 1; index <= 2; index++)
            BinaryJournalTestSegmentWriter.WriteJournalSegment(dir, index, BinaryJournalTestSegmentWriter.BuildPutRecord(Convert.ToUInt64(index), "k", "v"));

        var signal = new JournalCapacityResyncSignal();
        var worker = CreateWorker(dir, signal, out var passes);

        worker.ScheduleRetentionCleanup(SnapshotState(1, 2));
        await passes.WaitUntilAsync(static p => !p.IsEmpty, cancellationToken);

        _ = await Assert.That(signal.TryTake(out _, out _)).IsFalse();
        _ = await Assert.That(File.Exists(BinaryJournalTestSegmentWriter.SegmentPath(dir, 1))).IsTrue();
    }

    /// <summary>A pass never deletes the replay floor segment, the active segment or a roll target above it, and records nothing when it deleted nothing.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task PassKeepsReplayFloorActiveAndTarget(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("retention-worker-keep");
        for (var index = 2; index <= 4; index++)
            BinaryJournalTestSegmentWriter.WriteJournalSegment(dir, index, BinaryJournalTestSegmentWriter.BuildPutRecord(Convert.ToUInt64(index), "k", "v"));

        var signal = new JournalCapacityResyncSignal();
        var worker = CreateWorker(dir, signal, out var passes);

        worker.ScheduleRetentionCleanup(SnapshotState(3, 2));
        await passes.WaitUntilAsync(static p => !p.IsEmpty, cancellationToken);

        _ = await Assert.That(signal.TryTake(out _, out _)).IsFalse();
        for (var index = 2; index <= 4; index++)
            _ = await Assert.That(File.Exists(BinaryJournalTestSegmentWriter.SegmentPath(dir, index))).IsTrue();
    }

    /// <summary>A pass deletes only the segments below the replay floor and tells the journal exactly how many segments and bytes it freed.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task PassRecordsFreedCapacity(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("retention-worker-capacity");
        for (var index = 1; index <= 4; index++)
            BinaryJournalTestSegmentWriter.WriteJournalSegment(dir, index, BinaryJournalTestSegmentWriter.BuildPutRecord(Convert.ToUInt64(index), "k", "v"));

        var deletedLength = new FileInfo(BinaryJournalTestSegmentWriter.SegmentPath(dir, 1)).Length + new FileInfo(BinaryJournalTestSegmentWriter.SegmentPath(dir, 2)).Length;
        var signal = new JournalCapacityResyncSignal();
        var worker = CreateWorker(dir, signal, out var passes);

        worker.ScheduleRetentionCleanup(SnapshotState(3, 3));
        await passes.WaitUntilAsync(static p => !p.IsEmpty, cancellationToken);

        _ = await Assert.That(signal.TryTake(out var segments, out var bytes)).IsTrue();
        _ = await Assert.That(segments).IsEqualTo(2);
        _ = await Assert.That(bytes).IsEqualTo(deletedLength);
        _ = await Assert.That(File.Exists(BinaryJournalTestSegmentWriter.SegmentPath(dir, 1))).IsFalse();
        _ = await Assert.That(File.Exists(BinaryJournalTestSegmentWriter.SegmentPath(dir, 2))).IsFalse();
    }

    /// <summary>
    /// After a stop, the pass already running finishes but no further pass starts: work queued behind it before the stop is dropped and work
    /// scheduled after the stop is ignored.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task StoppedWorkerStartsNoFurtherPass(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("retention-worker-stop");
        using var probe = new FirstPassProbe(cancellationToken);
        var readiness = IRetentionCleanupReadinessStatus.Mock(MockBehavior.Strict);
        _ = readiness.RecordWriteOutcome(Arg.Any<bool>()).Callback(Bind.To<FirstPassProbe, Action<bool>>(probe, static pass => _ => pass.RecordPass()));
        var context = new RetentionContext(dir, null, NullLogger.Instance, NoOpRetentionFailureMetrics.Instance);
        var worker = new RetentionWorker(context, readiness.Object, new JournalCapacityResyncSignal());

        worker.ScheduleRetentionCleanup(new State { CurrentJournal = 1 });
        await probe.WaitUntilEndingAsync();
        worker.ScheduleRetentionCleanup(new State { CurrentJournal = 2 });

        var stopping = Task.Factory.StartNew(static state => (state as RetentionWorker)!.Stop(), worker, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);
        try
        {
            await worker.WaitUntilAsync(static w => w.IsStopped, cancellationToken);
            _ = await Assert.That(stopping.IsCompleted).IsFalse();
        }
        finally
        {
            await Task.WhenAll(probe.ReleaseAsync(), stopping);
        }

        worker.ScheduleRetentionCleanup(new State { CurrentJournal = 3 });

        // A further pass on the empty directory would report within milliseconds; the window only bounds how long the test waits for it.
        _ = await Assert.That(await probe.WaitForSecondPassAsync(TimeSpan.FromMilliseconds(500))).IsFalse();
    }

    /// <summary>Unordered files are filtered by the replay floor and only successful deletes release capacity, even after a failed delete.</summary>
    /// <param name="failOneDelete">Whether the first obsolete index cannot be deleted.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task UnorderedDeletesReleaseExactCapacity(bool failOneDelete, CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("retention-worker-unordered");
        foreach (var index in new[] { 9, 1, 3, 2, 4 })
            await File.WriteAllBytesAsync(BinaryJournalTestSegmentWriter.SegmentPath(dir, index), new byte[index], cancellationToken);
        var firstPath = BinaryJournalTestSegmentWriter.SegmentPath(dir, 1);
        var secondPath = BinaryJournalTestSegmentWriter.SegmentPath(dir, 2);
        var failedPath = new StrongBox<string?>();
        var attempts = 0;
        var realFiles = new FileOperations();
        var fileOperations = IStorageFileOperations.Mock(MockBehavior.Strict);
        _ = fileOperations.TryDelete(Arg.Any<string>()).Returns(path =>
        {
            if (Interlocked.Increment(ref attempts) != 1 || !failOneDelete)
                return realFiles.TryDelete(path);
            failedPath.Value = path;
            return false;
        });
        var signal = new JournalCapacityResyncSignal();
        var worker = CreateWorker(dir, signal, out var passes, fileOperations.Object);

        worker.ScheduleRetentionCleanup(SnapshotState(4, 3));
        await passes.WaitUntilAsync(static p => !p.IsEmpty, cancellationToken);

        var expectedBytes = 3L;
        if (failedPath.Value is { } failed)
            expectedBytes -= new FileInfo(failed).Length;

        _ = await Assert.That(passes).Contains(failOneDelete);
        _ = await Assert.That(Volatile.Read(ref attempts)).IsEqualTo(2);
        _ = await Assert.That(signal.TryTake(out var segments, out var bytes)).IsTrue();
        _ = await Assert.That(segments).IsEqualTo(failOneDelete ? 1 : 2);
        _ = await Assert.That(bytes).IsEqualTo(expectedBytes);
        _ = await Assert.That(File.Exists(firstPath)).IsEqualTo(string.Equals(failedPath.Value, firstPath, StringComparison.Ordinal));
        _ = await Assert.That(File.Exists(secondPath)).IsEqualTo(string.Equals(failedPath.Value, secondPath, StringComparison.Ordinal));
        foreach (var index in new[] { 3, 4, 9 })
            _ = await Assert.That(File.Exists(BinaryJournalTestSegmentWriter.SegmentPath(dir, index))).IsTrue();
    }

    private static RetentionWorker CreateWorker(string dir, JournalCapacityResyncSignal signal, out ConcurrentQueue<bool> passes, IStorageFileOperations? fileOperations = null)
    {
        var outcomes = new ConcurrentQueue<bool>();
        var readiness = IRetentionCleanupReadinessStatus.Mock(MockBehavior.Strict);
        _ = readiness.RecordWriteOutcome(Arg.Any<bool>()).Callback(outcomes.Enqueue);
        passes = outcomes;
        return new RetentionWorker(new RetentionContext(dir, fileOperations, NullLogger.Instance, NoOpRetentionFailureMetrics.Instance), readiness.Object, signal);
    }

    private static State SnapshotState(int currentJournal, int replayFrom) => new()
    {
        CurrentJournal = currentJournal,
        NextSequence = 10,
        LastSnapshot = new SnapshotRef { Index = 1, CreatedUtc = DateTime.UtcNow, ReplayFromJournalSegment = replayFrom },
    };

    /// <summary>Holds the first retention pass at its outcome report until the test releases it, and counts the passes.</summary>
    private sealed class FirstPassProbe : IDisposable
    {
        private readonly CancellationToken _cancellationToken;
        private readonly TaskCompletionSource _done = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource _ending = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly ManualResetEventSlim _release = new();
        private readonly TaskCompletionSource _second = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private int _passes;

        internal FirstPassProbe(CancellationToken cancellationToken)
        {
            _cancellationToken = cancellationToken;
        }

        public void Dispose() => _release.Dispose();

        internal void RecordPass()
        {
            if (Interlocked.Increment(ref _passes) != 1)
            {
                _ = _second.TrySetResult();
                return;
            }

            _ = _ending.TrySetResult();
            _release.Wait(_cancellationToken);
            _ = _done.TrySetResult();
        }

        internal Task ReleaseAsync()
        {
            _release.Set();
            return _done.Task.WaitAsync(_cancellationToken);
        }

        internal async Task<bool> WaitForSecondPassAsync(TimeSpan window)
        {
            try
            {
                await _second.Task.WaitAsync(window, TimeProvider.System, _cancellationToken).ConfigureAwait(false);
                return true;
            }
            catch (TimeoutException)
            {
                return false;
            }
        }

        internal Task WaitUntilEndingAsync() => _ending.Task.WaitAsync(_cancellationToken);
    }
}
