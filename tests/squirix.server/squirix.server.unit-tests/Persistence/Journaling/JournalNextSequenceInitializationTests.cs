using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Storage;
using Squirix.Server.Storage.Journaling;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Manifest;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.UnitTests.Support;
using Squirix.Testing;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Persistence.Journaling;

/// <summary>Verifies journal coordinator sequence initialization scans only the active manifest journal range.</summary>
[Immutable]
public sealed class JournalNextSequenceInitializationTests : IsolatedStorageTestBase
{
    /// <summary>A segment above the manifest journal that holds frames fails startup instead of feeding the sequence scan.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task FramesAboveManifestJournalFailScan(CancellationToken cancellationToken)
    {
        var persistence = NewPersistence(Dir);
        using var manifestStore = new Ledger(persistence, NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance);
        var envelope = BinaryJournalTestSegmentWriter.BuildPutRecord(20UL, "k", "v");
        WalTestJournal.WriteSegment(JournalPaths.BuildSegmentPath(Dir, 1), BinaryJournalTestSegmentWriter.BuildPutRecord(1UL, "first", "v"));
        WalTestJournal.WriteSegment(JournalPaths.BuildSegmentPath(Dir, 2), envelope);
        var manifest = new State
        {
            CurrentJournal = 1,
            NextSequence = 2,
            LastSnapshot = null,
        };
        await manifestStore.WriteAsync(manifest, cancellationToken);
        var current = await manifestStore.ReadCurrentOrDefaultAsync(cancellationToken);

        var failure = NodeExceptionAssert.For<InvalidDataException>().Throws(
            (persistence, current, manifestStore),
            static state => _ = JournalCoordinatorFactory.PrepareHosted(state.persistence, state.current, [], CancellationToken.None));
        _ = await Assert.That(failure.Message).Contains("Unpublished WAL segment contains data", StringComparison.Ordinal);
    }

    /// <summary>Disjoint topology (manifest current journal newer than any segment) fails the same way as journal-only recovery.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task InitFailsOnMissingLastSegment(CancellationToken cancellationToken)
    {
        var persistence = NewPersistence(Dir);
        using var manifestStore = new Ledger(persistence, NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance);
        var only = BinaryJournalTestSegmentWriter.BuildPutRecord(1UL, "only", "v");
        WalTestJournal.WriteSegment(JournalPaths.BuildSegmentPath(Dir, 1), only);
        var state = new State
        {
            CurrentJournal = 3,
            NextSequence = 2,
            LastSnapshot = null,
        };
        await manifestStore.WriteAsync(state, cancellationToken);
        var manifest = await manifestStore.ReadCurrentOrDefaultAsync(cancellationToken);
        var ex = NodeExceptionAssert.For<InvalidDataException>().Throws(
            (persistence, manifest, manifestStore),
            static p => JournalCoordinatorFactory.PrepareHosted(p.persistence, p.manifest, [], CancellationToken.None));

        _ = await Assert.That(ex.Message).Contains("Missing or unexpected WAL segment", StringComparison.Ordinal);
    }

    /// <summary>CRC corruption in a segment covered by a snapshot does not affect sequence initialization.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ObsoleteSegmentCorruptionIgnored(CancellationToken cancellationToken)
    {
        var persistence = NewPersistence(Dir);
        var manifest = new State
        {
            CurrentJournal = 2,
            NextSequence = 10,
            LastSnapshot = new SnapshotRef { Index = 1, ReplayFromJournalSegment = 2, LastAppliedSequence = 9 },
        };
        using (var publisher = new Ledger(persistence, NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance))
            await publisher.WriteAsync(manifest, cancellationToken);

        // Recreate a leftover segment only after the previous retention worker has stopped.
        using var manifestStore = new Ledger(persistence, NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance);
        var obsoletePath = PathKit.Combine(Dir, $"{FilePrefixes.Journal}000001{FileExtensions.Journal}");
        var stale = BinaryJournalTestSegmentWriter.BuildPutRecord(1UL, "stale", "x");
        WalTestJournal.WriteSegment(obsoletePath, stale);
        var bytes = await File.ReadAllBytesAsync(obsoletePath, cancellationToken);
        bytes[^1] ^= 0xFF;
        await File.WriteAllBytesAsync(obsoletePath, bytes, cancellationToken);

        var live = BinaryJournalTestSegmentWriter.BuildPutRecord(10UL, "live", "y");
        WalTestJournal.WriteSegment(JournalPaths.BuildSegmentPath(Dir, 2), live);

        await using var journal = await WalTestJournal.OpenAsync(persistence, manifestStore, TimeProvider.System, cancellationToken);
        _ = await Assert.That(journal.NextSequence).IsEqualTo(11UL);
    }

    /// <summary>The next sequence follows the active range above the snapshot floor.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task SequenceDerivesActiveManifestJournal(CancellationToken cancellationToken)
    {
        var persistence = NewPersistence(Dir);
        var manifest = new State
        {
            CurrentJournal = 3,
            NextSequence = 5,
            LastSnapshot = new SnapshotRef { Index = 1, ReplayFromJournalSegment = 3, LastAppliedSequence = 4 },
        };
        using (var publisher = new Ledger(persistence, NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance))
            await publisher.WriteAsync(manifest, cancellationToken);

        // Recreate a leftover segment only after the previous retention worker has stopped.
        using var manifestStore = new Ledger(persistence, NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance);
        var old = BinaryJournalTestSegmentWriter.BuildPutRecord(1UL, "old", "a");
        var live = BinaryJournalTestSegmentWriter.BuildPutRecord(5UL, "live", "b");
        var live2 = BinaryJournalTestSegmentWriter.BuildPutRecord(6UL, "live2", "c");
        WalTestJournal.WriteSegment(JournalPaths.BuildSegmentPath(Dir, 1), old);
        WalTestJournal.WriteSegment(JournalPaths.BuildSegmentPath(Dir, 3), live, live2);

        await using var journal = await WalTestJournal.OpenAsync(persistence, manifestStore, TimeProvider.System, cancellationToken);
        _ = await Assert.That(journal.NextSequence).IsEqualTo(7UL);
    }

    /// <summary>After a segment roll recorded in the manifest, a new writer continues monotonic allocation after checking the rolled segments.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task SequenceMonotonicAcrossSegmentRoll(CancellationToken cancellationToken)
    {
        var persistence = NewPersistence(Dir);
        using var manifestStore = new Ledger(persistence, NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance);

        var s1 = BinaryJournalTestSegmentWriter.BuildPutRecord(1UL, "s1", "a");
        var s2 = BinaryJournalTestSegmentWriter.BuildPutRecord(2UL, "s2", "b");
        var s2B = BinaryJournalTestSegmentWriter.BuildPutRecord(3UL, "s2b", "c");
        WalTestJournal.WriteSegment(JournalPaths.BuildSegmentPath(Dir, 1), s1);
        WalTestJournal.WriteSegment(JournalPaths.BuildSegmentPath(Dir, 2), s2, s2B);
        var manifest = new State
        {
            CurrentJournal = 2,
            NextSequence = 4,
            LastSnapshot = null,
        };
        await manifestStore.WriteAsync(manifest, cancellationToken);
        await using var journal = await WalTestJournal.OpenAsync(persistence, manifestStore, TimeProvider.System, cancellationToken);
        _ = await Assert.That(journal.NextSequence).IsEqualTo(4UL);
        _ = await Assert.That(journal.CurrentSegmentIndex).IsEqualTo(2);

        var payload = JournalEntryPayloadKit.EncodePut("after");
        await journal.AppendPutUnderGateAsync(CacheKey.Default("after"), payload, cancellationToken);
        await journal.AwaitDurabilityCommitAsync(cancellationToken);
        _ = await Assert.That(journal.NextSequence).IsEqualTo(5UL);
    }

    /// <summary>LastAppliedSequence from snapshot metadata raises the sequence floor before scanning the active journal tail.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task SequenceRespectsSnapshotScan(CancellationToken cancellationToken)
    {
        var persistence = NewPersistence(Dir);
        using var manifestStore = new Ledger(persistence, NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance);
        var envelope = BinaryJournalTestSegmentWriter.BuildPutRecord(51UL, "k", "v");
        WalTestJournal.WriteSegment(JournalPaths.BuildSegmentPath(Dir, 2), envelope);
        var manifest = new State
        {
            CurrentJournal = 2,
            NextSequence = 1,
            LastSnapshot = new SnapshotRef
            {
                Index = 1,
                CreatedUtc = DateTime.UtcNow,
                LastAppliedSequence = 50,
                ReplayFromJournalSegment = 2,
            },
        };
        await manifestStore.WriteAsync(manifest, cancellationToken);
        await using var journal = await WalTestJournal.OpenAsync(persistence, manifestStore, TimeProvider.System, cancellationToken);
        _ = await Assert.That(journal.NextSequence).IsEqualTo(52UL);
    }

    /// <summary>Truncated tail in the active segment still caps the discovered sequence the same way as full-file replay.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task TruncatedTailBoundsSequence(CancellationToken cancellationToken)
    {
        var persistence = NewPersistence(Dir);
        using var manifestStore = new Ledger(persistence, NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance);
        var path = PathKit.Combine(Dir, $"{FilePrefixes.Journal}000002{FileExtensions.Journal}");
        var a = BinaryJournalTestSegmentWriter.BuildPutRecord(5UL, "a", "x");
        var b = BinaryJournalTestSegmentWriter.BuildPutRecord(6UL, "b", "y");
        WalTestJournal.WriteSegment(path, a, b);
        using (var handle = File.OpenHandle(path, FileMode.Open, FileAccess.ReadWrite, FileShare.ReadWrite))
            RandomAccess.SetLength(handle, RandomAccess.GetLength(handle) - 1);

        var manifest = new State
        {
            CurrentJournal = 2,
            NextSequence = 5,
            LastSnapshot = new SnapshotRef { Index = 1, ReplayFromJournalSegment = 2, LastAppliedSequence = 4 },
        };
        await manifestStore.WriteAsync(manifest, cancellationToken);

        await using var journal = await WalTestJournal.OpenAsync(persistence, manifestStore, TimeProvider.System, cancellationToken);
        _ = await Assert.That(journal.NextSequence).IsEqualTo(6UL);
    }

    private static PersistenceOptions NewPersistence(string dataDir) => new()
    {
        DataDir = dataDir,
        JournalMaxSegmentMb = 16,
    };
}
