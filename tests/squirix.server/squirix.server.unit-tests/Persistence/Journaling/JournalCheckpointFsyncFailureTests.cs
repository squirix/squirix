using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Storage;
using Squirix.Server.Storage.Journaling;
using Squirix.Server.Storage.Journaling.Codec;
using Squirix.Server.Storage.Manifest;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Persistence.Journaling;

/// <summary>An admitted WAL append must observe a failed sync even when the caller cancels while I/O is pending.</summary>
[Immutable]
public sealed class JournalCheckpointFsyncFailureTests : IsolatedStorageTestBase
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(5);

    private static readonly byte[] Payload = [1, 2, 3];

    /// <summary>A checkpoint waiter cancelled while its fsync is in flight observes the fsync failure instead of hanging.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task CancelledCheckpointObservesFsyncFailure(CancellationToken cancellationToken)
    {
        var options = CreateOptions();
        using var manifestStore = new Ledger(options, NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance);
        using var writer = new FailingFsyncSegmentWriter(true);
        await using var journal = await WalTestJournal.OpenDeviceAsync(options, manifestStore, writer, NullLoggerFactory.Instance, TimeProvider.System, cancellationToken);
        using var waiterCancellation = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var pending = journal.AppendPutUnderGateAsync(new CacheKey("ns", "k"), Payload, waiterCancellation.Token).AsTask();
        try
        {
            await writer.FsyncEntered.Task.WaitAsync(Bound, TimeProvider.System, cancellationToken);
            await waiterCancellation.CancelAsync();
        }
        finally
        {
            writer.ReleaseFsync();
        }

        var thrown = await NodeAsyncAssert.ThrowsAsync<IOException>(pending, Bound, TimeProvider.System, cancellationToken);
        _ = await Assert.That(thrown).IsSameReferenceAs(writer.Failure);
        _ = await NodeAsyncAssert.ThrowsAsync<IOException>(journal.StopAsync(), Bound, TimeProvider.System, cancellationToken);
        _ = await Assert.That(journal.GetJournalThreadFailure()).IsNotNull();
    }

    /// <summary>A failed checkpoint fsync faults the waiter with the I/O error and fails the journal pipeline.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task FailedCheckpointFsyncFaultsWaiter(CancellationToken cancellationToken)
    {
        var options = CreateOptions();
        using var manifestStore = new Ledger(options, NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance);
        using var writer = new FailingFsyncSegmentWriter(false);
        await using var journal = await WalTestJournal.OpenDeviceAsync(options, manifestStore, writer, NullLoggerFactory.Instance, TimeProvider.System, cancellationToken);
        var thrown = await NodeAsyncAssert.ThrowsAsync<IOException>(journal.AppendPutUnderGateAsync(new CacheKey("ns", "k"), Payload, cancellationToken), Bound, TimeProvider.System, cancellationToken);

        // The pipeline failure is latched before the checkpoint ack faults, so the faulted waiter already observes it.
        _ = await Assert.That(thrown).IsSameReferenceAs(writer.Failure);
        _ = await Assert.That(journal.GetJournalThreadFailure()).IsSameReferenceAs(writer.Failure);
    }

    private PersistenceOptions CreateOptions() => new()
    {
        DataDir = Dir,
        JournalMaxSegmentMb = 4,
    };

    private sealed class FailingFsyncSegmentWriter : IJournalSegmentWriter
    {
        private static readonly TimeSpan FsyncHoldLimit = TimeSpan.FromSeconds(60);

        private readonly ManualResetEventSlim _fsyncRelease;
        private int _disposed;

        internal FailingFsyncSegmentWriter(bool holdFsync)
        {
            _fsyncRelease = new ManualResetEventSlim(!holdFsync);
        }

        long IJournalSegmentWriter.Length => WalBlockHeader.Segment.Length;

        internal IOException Failure { get; } = new("simulated fsync failure");

        internal TaskCompletionSource FsyncEntered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        /// <summary>Releases the fsync gate.</summary>
        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 0)
                _fsyncRelease.Dispose();
        }

        void IJournalSegmentWriter.FlushToDisk()
        {
            _ = FsyncEntered.TrySetResult();
            if (!_fsyncRelease.Wait(FsyncHoldLimit))
                throw new TimeoutException($"The fsync gate was not released within {FsyncHoldLimit}.");

            throw Failure;
        }

        void IJournalSegmentWriter.OpenSegment(string path, bool append)
        {
        }

        void IJournalSegmentWriter.Truncate(long length)
        {
        }

        void IJournalSegmentWriter.Write(ReadOnlySpan<byte> buffer, long fileOffset)
        {
        }

        internal void ReleaseFsync() => _fsyncRelease.Set();
    }
}
