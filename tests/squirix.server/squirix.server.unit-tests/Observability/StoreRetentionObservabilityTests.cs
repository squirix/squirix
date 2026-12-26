using System;
using System.Collections.Generic;
using System.Diagnostics.Metrics;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Logging;
using Squirix.Server.Node.Observability;
using Squirix.Server.Storage;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Manifest;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.UnitTests.Support;
using Squirix.Testing;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Observability;

/// <summary>Tests that manifest retention cleanup failures are observable without breaking manifest commits.</summary>
[Immutable]
public sealed class StoreRetentionObservabilityTests : ServerUnitTestBase
{
    private static readonly Meter RetentionFailureMeter = new("Squirix");
    private static readonly ManifestRetentionFailureMetrics RetentionFailureMetrics = new(RetentionFailureMeter);

    /// <summary>Ensures a failed obsolete journal segment delete emits the journal failure metric and log while the manifest commit succeeds.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task JournalFailureObservableOnWrite(CancellationToken cancellationToken)
    {
        using var sink = new MeasurementSink("Squirix");
        var logger = new CollectingLogger();
        using var dir = new TempDirectory("journal-retention-delete-failure");
        var staleJournalSegment = PathKit.Combine(dir, StoreTestSupport.JournalSegment000001);
        var currentJournalPath = PathKit.Combine(dir, StoreTestSupport.JournalSegment000003);
        await File.WriteAllTextAsync(staleJournalSegment, "stale journal", cancellationToken);
        await File.WriteAllTextAsync(PathKit.Combine(dir, StoreTestSupport.JournalSegment000002), "obsolete journal", cancellationToken);
        await File.WriteAllTextAsync(currentJournalPath, "current journal", cancellationToken);
        var options = new PersistenceOptions { DataDir = dir };
        using var store = new Ledger(options, logger, RetentionFailureMetrics, null, new DeleteFailingStorageFileOperations(staleJournalSegment));
        await store.WriteAsync(
            new State
            {
                CurrentJournal = 3,
                LastSnapshot = new SnapshotRef
                {
                    Index = 1,
                    CreatedUtc = DateTime.UtcNow,
                    LastAppliedSequence = 20,
                    ReplayFromJournalSegment = 3,
                },
            },
            cancellationToken);

        await logger.WaitUntilAsync(
            static log => log.Entries.Exists(static entry =>
                entry.Level is ServerLogLevel.Warning && entry.Message.Contains("journal_segment", StringComparison.OrdinalIgnoreCase)),
            cancellationToken);

        _ = await Assert.That(File.Exists(currentJournalPath)).IsTrue();
        _ = await Assert.That(File.Exists(staleJournalSegment)).IsTrue();
        _ = await Assert.That(logger.Entries)
                        .Contains(static entry => entry.Level is ServerLogLevel.Warning && entry.Message.Contains("journal_segment", StringComparison.OrdinalIgnoreCase));
        _ = await Assert.That(
            sink.HasEvent(
                "squirix_storage_retention_delete_failures_total",
                ("artifact", ManifestRetentionArtifactKind.JournalSegment),
                ("outcome", ManifestRetentionFailureOutcome.DeleteFailed))).IsTrue();

        RestoreNormalAttributes(staleJournalSegment);
    }

    /// <summary>Ensures repeated retention cleanup failures degrade readiness while manifest commits keep succeeding.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task RepeatedRetentionFailuresDegradeReady(CancellationToken cancellationToken)
    {
        var logger = new CollectingLogger();
        using var dir = new TempDirectory("manifest-retention-readiness");
        var options = new PersistenceOptions
        {
            DataDir = dir,
            RetentionCleanupDegradedWrites = 2,
            RetentionCleanupDegradedWindowFailures = 10,
        };
        var readiness = new RetentionCleanupReadiness(options, TimeProvider.System);
        var staleSnapshot = PathKit.Combine(dir, StoreTestSupport.Snapshot000001);
        await File.WriteAllTextAsync(staleSnapshot, "stale snapshot", cancellationToken);
        using var store = new Ledger(options, logger, RetentionFailureMetrics, readiness, new DeleteFailingStorageFileOperations(staleSnapshot));

        await store.WriteAsync(CreateSnapshotState(1), cancellationToken);
        await readiness.WaitUntilAsync(static r => r.ConsecutiveWriteFailures == 1, cancellationToken);
        _ = await Assert.That(readiness.IsDegraded).IsFalse();
        _ = await Assert.That(readiness.ConsecutiveWriteFailures).IsEqualTo(1);

        await store.WriteAsync(CreateSnapshotState(2), cancellationToken);
        await readiness.WaitUntilAsync(static r => r is { IsDegraded: true, ConsecutiveWriteFailures: 2 }, cancellationToken);
        _ = await Assert.That(readiness.IsDegraded).IsTrue();
        _ = await Assert.That(readiness.ConsecutiveWriteFailures).IsEqualTo(2);

        RestoreNormalAttributes(staleSnapshot);
    }

    /// <summary>Ensures a failed snapshot retention delete emits the snapshot failure metric and log while the manifest commit succeeds.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task SnapshotFailureObservableOnWrite(CancellationToken cancellationToken)
    {
        using var sink = new MeasurementSink("Squirix");
        var logger = new CollectingLogger();
        using var dir = new TempDirectory("snapshot-retention-delete-failure");
        var staleSnapshot = PathKit.Combine(dir, StoreTestSupport.Snapshot000001);
        var currentSnapshot = PathKit.Combine(dir, StoreTestSupport.Snapshot000002);
        await File.WriteAllTextAsync(staleSnapshot, "stale snapshot", cancellationToken);
        await File.WriteAllTextAsync(currentSnapshot, "current snapshot", cancellationToken);
        var options = new PersistenceOptions
        {
            DataDir = dir,
        };
        using var store = new Ledger(options, logger, RetentionFailureMetrics, null, new DeleteFailingStorageFileOperations(staleSnapshot));
        await store.WriteAsync(
            new State
            {
                CurrentJournal = 2,
                LastSnapshot = new SnapshotRef
                {
                    Index = 2,
                    CreatedUtc = DateTime.UtcNow,
                    LastAppliedSequence = 20,
                    ReplayFromJournalSegment = 2,
                },
            },
            cancellationToken);

        await logger.WaitUntilAsync(
            static log => log.Entries.Exists(static entry => entry.Level is ServerLogLevel.Warning && entry.Message.Contains("snapshot", StringComparison.OrdinalIgnoreCase)),
            cancellationToken);

        _ = await Assert.That(File.Exists(currentSnapshot)).IsTrue();
        _ = await Assert.That(File.Exists(staleSnapshot)).IsTrue();
        _ = await Assert.That(logger.Entries)
                        .Contains(static entry => entry.Level is ServerLogLevel.Warning && entry.Message.Contains("snapshot", StringComparison.OrdinalIgnoreCase));
        _ = await Assert.That(
            sink.HasEvent(
                "squirix_storage_retention_delete_failures_total",
                ("artifact", ManifestRetentionArtifactKind.Snapshot),
                ("outcome", ManifestRetentionFailureOutcome.DeleteFailed))).IsTrue();

        RestoreNormalAttributes(staleSnapshot);
    }

    private static State CreateSnapshotState(int currentJournal) => new()
    {
        CurrentJournal = currentJournal,
        LastSnapshot = new SnapshotRef { Index = 2, CreatedUtc = DateTime.UtcNow },
    };

    private static void RestoreNormalAttributes(string path)
    {
        if (File.Exists(path))
            File.SetAttributes(path, FileAttributes.Normal);
    }

    [Immutable]
    private sealed class CollectingLogger : IServerLogger<Ledger>
    {
        internal List<(ServerLogLevel Level, string Message)> Entries { get; } = [];

        IDisposable? IServerLogger.BeginScope<TState>(TState state) => null;

        bool IServerLogger.IsEnabled(ServerLogLevel logLevel) => true;

        void IServerLogger.Log<TState>(ServerLogLevel logLevel, ServerLogEventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) =>
            Entries.Add((logLevel, formatter(state, exception)));
    }

    [Immutable]
    private sealed class DeleteFailingStorageFileOperations : IStorageFileOperations
    {
        private readonly FileOperations _inner = new();
        private readonly string _retainedPath;

        internal DeleteFailingStorageFileOperations(string retainedPath)
        {
            _retainedPath = retainedPath;
        }

        bool IStorageFileOperations.PublishSnapshot(string tempPath, string finalPath) => _inner.PublishSnapshot(tempPath, finalPath);

        bool IStorageFileOperations.TryDelete(string path) => !string.Equals(path, _retainedPath, StringComparison.OrdinalIgnoreCase) && _inner.TryDelete(path);
    }
}
