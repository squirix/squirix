using System;
using System.Collections.Concurrent;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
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

namespace Squirix.Server.UnitTests.Persistence;

/// <summary>Unit tests covering automatic retention cleanup of snapshots and journal segments.</summary>
public sealed class RetentionPolicyTests : IsolatedStorageTestBase
{
    /// <summary>Verifies a snapshot whose delete failed is deleted by the next retention run.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task FailedSnapshotDeleteRetriedOnNextRun(CancellationToken cancellationToken)
    {
        var passes = new ConcurrentQueue<bool>();
        var readiness = IRetentionCleanupReadinessStatus.Mock(MockBehavior.Strict);
        _ = readiness.RecordWriteOutcome(Arg.Any<bool>()).Callback(passes.Enqueue);
        var fileOperations = new FailFirstDeleteFileOperations(SnapshotPath(1));
        using var store = new Ledger(StoreTestSupport.CreateOptions(Dir), NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance, readiness.Object, fileOperations);

        CreateSnapshot(1);
        CreateSnapshot(2);
        await store.WriteAsync(CreateSnapshotState(2), cancellationToken);
        await passes.WaitUntilAsync(static queue => !queue.IsEmpty, cancellationToken);

        _ = await Assert.That(File.Exists(SnapshotPath(1))).IsTrue();
        _ = await Assert.That(passes).Contains(true);

        store.EnqueueRoll(2, 10, static () => { }, static _ => { });
        await WaitUntilDeletedAsync(SnapshotPath(1), cancellationToken);

        _ = await Assert.That(File.Exists(SnapshotPath(2))).IsTrue();
    }

    /// <summary>Verifies a manifest that names no snapshot makes retention delete no snapshot.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ManifestWithoutSnapshotKeepsAllSnapshots(CancellationToken cancellationToken)
    {
        var passes = new ConcurrentQueue<bool>();
        var readiness = IRetentionCleanupReadinessStatus.Mock(MockBehavior.Strict);
        _ = readiness.RecordWriteOutcome(Arg.Any<bool>()).Callback(passes.Enqueue);
        using var store = new Ledger(StoreTestSupport.CreateOptions(Dir), NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance, readiness.Object);

        CreateSnapshot(1);
        CreateSnapshot(2);

        await store.WriteAsync(new State { CurrentJournal = 1 }, cancellationToken);
        await passes.WaitUntilAsync(static queue => !queue.IsEmpty, cancellationToken);

        _ = await Assert.That(File.Exists(SnapshotPath(1))).IsTrue();
        _ = await Assert.That(File.Exists(SnapshotPath(2))).IsTrue();
        _ = await Assert.That(passes).DoesNotContain(true);
    }

    /// <summary>Verifies a snapshot file left above the published one by a crash is kept after a restart and deleted once a later snapshot is published.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task RestartOrphanDeletedByLaterSnapshot(CancellationToken cancellationToken)
    {
        CreateSnapshot(3);
        using (var first = new Ledger(StoreTestSupport.CreateOptions(Dir), NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance))
            await first.WriteAsync(CreateSnapshotState(3), cancellationToken);

        CreateSnapshot(4);
        using var store = new Ledger(StoreTestSupport.CreateOptions(Dir), NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance);
        _ = await store.ReadCurrentOrDefaultAsync(cancellationToken);

        CreateSnapshot(2);
        store.EnqueueRoll(2, 10, static () => { }, static _ => { });
        await WaitUntilDeletedAsync(SnapshotPath(2), cancellationToken);

        _ = await Assert.That(File.Exists(SnapshotPath(4))).IsTrue();

        CreateSnapshot(5);
        await store.WriteSnapshotAsync(CreateSnapshotState(5), cancellationToken);
        await WaitUntilDeletedAsync(SnapshotPath(4), cancellationToken);

        _ = await Assert.That(File.Exists(SnapshotPath(5))).IsTrue();
    }

    /// <summary>Verifies a snapshot file above the current one survives a retention run scheduled by a segment roll.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task RollKeepsSnapshotsAboveCurrent(CancellationToken cancellationToken)
    {
        using var store = new Ledger(StoreTestSupport.CreateOptions(Dir), NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance);

        CreateSnapshot(1);
        CreateSnapshot(3);
        CreateSnapshot(5);
        await store.WriteAsync(CreateSnapshotState(3), cancellationToken);
        await WaitUntilDeletedAsync(SnapshotPath(1), cancellationToken);

        CreateSnapshot(2);
        store.EnqueueRoll(2, 10, static () => { }, static _ => { });
        await WaitUntilDeletedAsync(SnapshotPath(2), cancellationToken);

        _ = await Assert.That(File.Exists(SnapshotPath(3))).IsTrue();
        _ = await Assert.That(File.Exists(SnapshotPath(5))).IsTrue();
    }

    /// <summary>Verifies retention deletes a snapshot only once both slots hold the manifest that names the newer one.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task SnapshotDeletedAfterBothSlotsMirrored(CancellationToken cancellationToken)
    {
        var operations = new SlotObservingFileOperations(Dir, SnapshotPath(1));
        using var store = new Ledger(StoreTestSupport.CreateOptions(Dir), NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance, fileOperations: operations);

        CreateSnapshot(1);
        CreateSnapshot(2);
        await store.WriteAsync(CreateSnapshotState(1), cancellationToken);
        await store.WriteAsync(CreateSnapshotState(2), cancellationToken);
        await WaitUntilDeletedAsync(SnapshotPath(1), cancellationToken);

        _ = await Assert.That(operations.SlotSnapshotsAtDelete.Length).IsEqualTo(2);
        _ = await Assert.That(operations.SlotSnapshotsAtDelete[0]).IsEqualTo(2);
        _ = await Assert.That(operations.SlotSnapshotsAtDelete[1]).IsEqualTo(2);
    }

    /// <summary>Verifies journal segments older than the current snapshot replay point are removed.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task WritesPruneSegmentsBeforeReplayPoint(CancellationToken cancellationToken)
    {
        var options = StoreTestSupport.CreateOptions(Dir);
        using var store = new Ledger(options, NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance);

        CreateJournalSegment(1);
        CreateJournalSegment(2);
        CreateJournalSegment(3);
        CreateSnapshot(4);

        await store.WriteAsync(
            new State
            {
                CurrentJournal = 3,
                LastSnapshot = new SnapshotRef
                {
                    Index = 4,
                    CreatedUtc = DateTime.UtcNow,
                    LastAppliedSequence = 40,
                    ReplayFromJournalSegment = 3,
                },
            },
            cancellationToken);

        var staleJournalPaths = (JournalPath(1), JournalPath(2));

        // The background retention worker drains asynchronously; give the cleanup the same explicit window the burst
        // tests use under parallel CI load.
        await staleJournalPaths.WaitUntilAsync(
            static paths => !File.Exists(paths.Item1) && !File.Exists(paths.Item2),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);

        _ = await Assert.That(File.Exists(JournalPath(1))).IsFalse();
        _ = await Assert.That(File.Exists(JournalPath(2))).IsFalse();
        _ = await Assert.That(File.Exists(JournalPath(3))).IsTrue();
    }

    /// <summary>Verifies every snapshot below the manifest's current one is deleted and the current one is kept.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task WritesPruneSnapshotsBelowCurrent(CancellationToken cancellationToken)
    {
        using var store = new Ledger(StoreTestSupport.CreateOptions(Dir), NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance);

        CreateSnapshot(1);
        CreateSnapshot(3);
        CreateSnapshot(4);

        await store.WriteAsync(CreateSnapshotState(4), cancellationToken);

        await WaitUntilDeletedAsync(SnapshotPath(1), cancellationToken);
        await WaitUntilDeletedAsync(SnapshotPath(3), cancellationToken);

        _ = await Assert.That(File.Exists(SnapshotPath(4))).IsTrue();
    }

    private static State CreateSnapshotState(int index) => new()
    {
        CurrentJournal = 1,
        LastSnapshot = new SnapshotRef
        {
            Index = index,
            CreatedUtc = DateTime.UtcNow,
            LastAppliedSequence = 10,
            ReplayFromJournalSegment = 1,
        },
    };

    private static Task WaitUntilDeletedAsync(string path, CancellationToken cancellationToken) => path.WaitUntilAsync(
        static value => !File.Exists(value),
        TimeSpan.FromSeconds(30),
        TimeProvider.System,
        cancellationToken);

    private void CreateJournalSegment(int index) => FileKit.WriteAllText(JournalPath(index), $"journal-{NodeInvariantIndexStrings.Format(index)}");

    private void CreateSnapshot(int index) => FileKit.WriteAllText(SnapshotPath(index), $"snapshot-{NodeInvariantIndexStrings.Format(index)}");

    private string JournalPath(int index) => Path.Join(Dir, $"{FilePrefixes.Journal}{NodeInvariantIndexStrings.FormatD6(index)}{FileExtensions.Journal}");

    private string SnapshotPath(int index) => Path.Join(Dir, $"{FilePrefixes.Snapshot}{NodeInvariantIndexStrings.FormatD6(index)}{FileExtensions.Snapshot}");

    /// <summary>File operations whose first delete of one path fails and whose later deletes succeed.</summary>
    private sealed class FailFirstDeleteFileOperations : IStorageFileOperations
    {
        private readonly FileOperations _inner = new();
        private readonly string _path;
        private int _failed;

        internal FailFirstDeleteFileOperations(string path)
        {
            _path = path;
        }

        bool IStorageFileOperations.PublishSnapshot(string tempPath, string finalPath) => _inner.PublishSnapshot(tempPath, finalPath);

        bool IStorageFileOperations.TryDelete(string path) =>
            !(string.Equals(path, _path, StringComparison.OrdinalIgnoreCase) && Interlocked.Exchange(ref _failed, 1) == 0) && _inner.TryDelete(path);
    }

    /// <summary>File operations that record the snapshot index each manifest slot names at the moment the watched file is deleted.</summary>
    private sealed class SlotObservingFileOperations : IStorageFileOperations
    {
        private readonly string _dir;
        private readonly FileOperations _inner = new();
        private readonly string _path;

        internal SlotObservingFileOperations(string dir, string path)
        {
            _dir = dir;
            _path = path;
        }

        internal int?[] SlotSnapshotsAtDelete { get; private set; } = [];

        bool IStorageFileOperations.PublishSnapshot(string tempPath, string finalPath) => _inner.PublishSnapshot(tempPath, finalPath);

        bool IStorageFileOperations.TryDelete(string path)
        {
            if (string.Equals(path, _path, StringComparison.OrdinalIgnoreCase))
                SlotSnapshotsAtDelete = [StoreTestSupport.ReadSlotManifest(_dir, 0).LastSnapshot?.Index, StoreTestSupport.ReadSlotManifest(_dir, 1).LastSnapshot?.Index];

            return _inner.TryDelete(path);
        }
    }
}
